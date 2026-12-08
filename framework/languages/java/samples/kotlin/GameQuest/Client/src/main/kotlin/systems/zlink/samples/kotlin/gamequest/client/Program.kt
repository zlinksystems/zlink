package systems.zlink.samples.kotlin.gamequest.client

import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.Properties
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import systems.zlink.framework.kotlin.ZLinkKotlinStreamConnector
import systems.zlink.framework.kotlin.await
import systems.zlink.framework.kotlin.kotlin
import systems.zlink.framework.kotlin.request
import systems.zlink.httpclient.ZLinkHttpClient
import systems.zlink.httpclient.kotlin.awaitRaw
import systems.zlink.httpclient.kotlin.fetch
import systems.zlink.samples.kotlin.gamequest.server.configuration.SampleNames
import systems.zlink.samples.kotlin.gamequest.server.configuration.SampleTimings
import systems.zlink.samples.kotlin.gamequest.shared.contracts.CollectItemMsg
import systems.zlink.samples.kotlin.gamequest.shared.contracts.CompleteMissionReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.CompleteMissionRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.EnterAreaMsg
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GameQuestServerAssertRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GetGameplaySnapshotReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GetGameplaySnapshotRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GetQuestProgressReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.GetQuestProgressRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.JoinSessionReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.JoinSessionRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.KillMonsterReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.KillMonsterRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestCompletedNotify
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestIds
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestProgress
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestProgressNotify
import systems.zlink.samples.kotlin.gamequest.shared.contracts.QuestStatuses
import systems.zlink.samples.kotlin.gamequest.shared.contracts.SyncQuestProgressReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.SyncQuestProgressRes
import systems.zlink.samples.kotlin.gamequest.shared.contracts.UnlockFeatureReq
import systems.zlink.samples.kotlin.gamequest.shared.contracts.UnlockFeatureRes
import systems.zlink.stream.connector.ZLinkStreamCompression
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions
import systems.zlink.stream.connector.ZLinkStreamDispatchMode

suspend fun main(args: Array<String>) {
    val options = GameQuestClientOptions.load(args)
    val apiA = createClient(options.apiAStreamEndpoint)
    val apiB = createClient(options.apiBStreamEndpoint)
    try {
        GameQuestClientScenario(options).run(apiA, apiB)
    } finally {
        apiA.close().await()
        apiB.close().await()
    }
    println(SampleNames.CompletedMarker)
}

private fun createClient(endpoint: String): ZLinkKotlinStreamConnector =
    ZLinkStreamConnectorFactory.create(
            ZLinkStreamConnectorOptions(
                URI.create(endpoint),
                ZLinkStreamDispatchMode.IMMEDIATE,
                SampleTimings.RequestTimeout,
                SampleTimings.RequestTimeout,
                2,
                SampleTimings.ConnectTimeout,
                true,
                Duration.ofSeconds(1),
                Duration.ofSeconds(5),
                true,
                Duration.ofMillis(250),
                Duration.ofSeconds(5),
                2.0,
                false,
                ZLinkStreamCompression.LZ4,
                null,
                null,
                null,
            )
        )
        .kotlin()

class GameQuestClientScenario(private val options: GameQuestClientOptions) {
    suspend fun run(
        apiAStream: ZLinkKotlinStreamConnector,
        apiBStream: ZLinkKotlinStreamConnector,
    ) = coroutineScope {
        apiAStream.connect().await()
        val joined = apiAStream.request<JoinSessionRes>(JoinSessionReq("player-alice")).await()
        ensure(joined.activeQuests.isEmpty())

        val firstProgress = async { apiAStream.waitFor<QuestProgressNotify>().await() }
        val firstKill =
            apiAStream
                .request<KillMonsterRes>(KillMonsterReq("player-alice", "wolf", "forest", "kill-1"))
                .await()
        ensure(firstKill.eventId == "player-alice-kill-1")
        val firstPush = firstProgress.await().payload()
        ensure(firstPush.playerId == "player-alice")
        ensure(firstPush.progress.questId == QuestIds.FirstHunt)
        ensure(firstPush.progress.currentCount == 1)

        val firstHuntCompleted =
            apiAStream
                .waitFor<QuestCompletedNotify>()
                .where { it.payload().progress.questId == QuestIds.FirstHunt }
                .let { wait -> async { wait.await() } }
        apiAStream
            .request<KillMonsterRes>(KillMonsterReq("player-alice", "wolf", "forest", "kill-2"))
            .await()
        val thirdKill =
            apiAStream
                .request<KillMonsterRes>(KillMonsterReq("player-alice", "wolf", "forest", "kill-3"))
                .await()
        ensure(thirdKill.eventId == "player-alice-kill-3")
        val firstHuntPush = firstHuntCompleted.await().payload()
        ensure(firstHuntPush.rewardGranted)
        ensure(firstHuntPush.progress.status == QuestStatuses.RewardGranted)

        val duplicate =
            apiAStream
                .request<KillMonsterRes>(KillMonsterReq("player-alice", "wolf", "forest", "kill-3"))
                .await()
        ensure(duplicate.eventId == thirdKill.eventId)

        val auctionCompleted =
            apiAStream
                .waitFor<QuestCompletedNotify>()
                .where { it.payload().progress.questId == QuestIds.OpenAuction }
                .let { wait -> async { wait.await() } }
        val auction =
            apiAStream
                .request<UnlockFeatureRes>(
                    UnlockFeatureReq("player-alice", "auction", "unlock-auction")
                )
                .await()
        ensure(auction.eventId == "player-alice-unlock-auction")
        ensure(auctionCompleted.await().payload().rewardGranted)
        val snapshot =
            post<GetGameplaySnapshotRes>(
                options.apiAHttpEndpoint,
                "/internal/snapshot",
                GetGameplaySnapshotReq("player-alice"),
            )
        ensure(snapshot.unlockedFeatureIds.contains("auction"))

        ensure(postRaw(options.missionAHttpEndpoint, "/self-check/owner/player-alice/close"))
        println("gamequest-close-requested player=player-alice")
        waitForCloseReplayRelease()
        val closeReplay =
            apiAStream.request<SyncQuestProgressRes>(SyncQuestProgressReq("player-alice")).await()
        ensure(hasProgress(closeReplay.updatedQuests, QuestIds.FirstHunt, 3))
        ensure(
            closeReplay.updatedQuests.any {
                it.questId == QuestIds.OpenAuction && it.status == QuestStatuses.RewardGranted
            }
        )
        println("gamequest-close-replay=completed")

        val tutorial =
            apiAStream
                .request<CompleteMissionRes>(
                    CompleteMissionReq("player-alice", "tutorial", "mission-tutorial")
                )
                .await()
        ensure(tutorial.eventId == "player-alice-mission-tutorial")
        apiAStream.send(EnterAreaMsg("player-alice", "ruins", "enter-ruins")).await()

        apiAStream.send(CollectItemMsg("player-bob", "healing-herb", 1, "herb-1")).await()
        waitForProjection("player-bob", QuestIds.HerbGathering, 1)

        apiBStream.connect().await()
        val bobJoined = apiBStream.request<JoinSessionRes>(JoinSessionReq("player-bob")).await()
        ensure(hasProgress(bobJoined.activeQuests, QuestIds.HerbGathering, 1))

        val herbCompleted =
            apiBStream
                .waitFor<QuestCompletedNotify>()
                .where { it.payload().progress.questId == QuestIds.HerbGathering }
                .let { wait -> async { wait.await() } }
        apiBStream.send(CollectItemMsg("player-bob", "healing-herb", 4, "herb-2")).await()
        val herbPush = herbCompleted.await().payload()
        ensure(herbPush.playerId == "player-bob")
        ensure(herbPush.rewardGranted)
        ensure(herbPush.progress.status == QuestStatuses.RewardGranted)

        ensure(
            postRaw(
                options.apiAHttpEndpoint,
                "/self-check/projection/player-bob/${QuestIds.HerbGathering}/delete",
            )
        )
        val missingProjection =
            apiBStream.request<GetQuestProgressRes>(GetQuestProgressReq("player-bob")).await()
        ensure(missingProjection.activeQuests.none { it.questId == QuestIds.HerbGathering })
        val rebuilt =
            post<QuestProgress>(
                options.apiAHttpEndpoint,
                "/self-check/projection/player-bob/${QuestIds.HerbGathering}/rebuild",
                "",
            )
        ensure(rebuilt.questId == QuestIds.HerbGathering)
        ensure(rebuilt.status == QuestStatuses.RewardGranted)
        val rebuiltProjection =
            apiBStream.request<GetQuestProgressRes>(GetQuestProgressReq("player-bob")).await()
        ensure(
            rebuiltProjection.activeQuests.any {
                it.questId == QuestIds.HerbGathering && it.status == QuestStatuses.RewardGranted
            }
        )

        ensure(
            postRaw(
                options.apiBHttpEndpoint,
                "/self-check/gameplay/kill-without-publish/player-alice",
            )
        )
        val sync =
            apiAStream.request<SyncQuestProgressRes>(SyncQuestProgressReq("player-alice")).await()
        ensure(sync.updatedQuests.any { it.questId == QuestIds.FirstHunt && it.currentCount >= 4 })
        val reconciled =
            apiBStream.request<GetQuestProgressRes>(GetQuestProgressReq("player-alice")).await()
        ensure(
            reconciled.activeQuests.any { it.questId == QuestIds.FirstHunt && it.currentCount >= 4 }
        )

        println("gamequest-owner-termination-ready player=player-alice")
        waitForOwnerTerminationRelease()
        val unavailable =
            runCatching {
                    apiAStream
                        .request<KillMonsterRes>(
                            KillMonsterReq(
                                "player-alice",
                                "wolf",
                                "forest",
                                "kill-after-owner-termination",
                            )
                        )
                        .await()
                }
                .exceptionOrNull()
        ensure(unavailable != null)

        apiAStream.close().await()
        val assertion = waitForServerAssertion()
        check(assertion.passed) {
            "GameQuest server assertion failed: ${assertion.evidence.filter { it.startsWith("failure:") }}"
        }
        println(SampleNames.ServerEvidenceMarker)
    }

    private suspend fun waitForServerAssertion(): GameQuestServerAssertRes {
        val deadline = Instant.now().plus(Duration.ofSeconds(10))
        var last: GameQuestServerAssertRes? = null
        while (Instant.now().isBefore(deadline)) {
            val current: GameQuestServerAssertRes =
                post(options.apiAHttpEndpoint, "/self-check/assert", "")
            last = current
            if (current.passed) {
                return current
            }
        }
        return last ?: error("Server assertion did not return a response")
    }

    private suspend fun waitForProjection(playerId: String, questId: String, currentCount: Int) {
        val deadline = Instant.now().plus(Duration.ofSeconds(10))
        do {
            val projection =
                post<GetQuestProgressRes>(options.apiAHttpEndpoint, "/quest/progress/$playerId", "")
            if (hasProgress(projection.activeQuests, questId, currentCount)) {
                return
            }
        } while (Instant.now().isBefore(deadline))
        error("Projection did not reach $questId=$currentCount")
    }

    private suspend fun waitForCloseReplayRelease() {
        waitForRelease("close-replay.release", "close replay")
    }

    private suspend fun waitForOwnerTerminationRelease() {
        waitForRelease("owner-terminated", "owner termination")
    }

    private suspend fun waitForRelease(fileName: String, scenario: String) {
        val release = Path.of(options.controlDirectory, fileName)
        repeat(SampleTimings.RunnerWaitAttempts) {
            if (Files.exists(release)) {
                return
            }
            delay(SampleTimings.RunnerWaitMillis)
        }
        error("Runner did not release the $scenario scenario")
    }

    private fun hasProgress(
        progress: List<QuestProgress>,
        questId: String,
        currentCount: Int,
    ): Boolean = progress.any { it.questId == questId && it.currentCount == currentCount }

    private suspend fun postRaw(base: String, path: String): Boolean {
        val response = ZLinkHttpClient.create(base).post(path).awaitRaw()
        return response.status() in 200..299
    }

    private suspend inline fun <reified T> post(base: String, path: String, body: Any): T {
        val request = ZLinkHttpClient.create(base).post(path)
        if (body !is String || body.isNotEmpty()) {
            request.body(body)
        }
        return request.fetch()
    }
}

data class GameQuestClientOptions(
    val apiAStreamEndpoint: String,
    val apiBStreamEndpoint: String,
    val apiAHttpEndpoint: String,
    val apiBHttpEndpoint: String,
    val missionAHttpEndpoint: String,
    val missionBHttpEndpoint: String,
    val controlDirectory: String,
) {
    companion object {
        fun load(args: Array<String>): GameQuestClientOptions {
            require(args.size == 2 && args[0] == "--config" && args[1].isNotBlank()) {
                "Usage: Client --config <path>"
            }
            val properties =
                Properties().apply { Files.newBufferedReader(Path.of(args[1])).use(::load) }
            fun required(name: String): String =
                requireNotNull(properties.getProperty(name)?.takeIf(String::isNotBlank)) {
                    "$name is required"
                }
            return GameQuestClientOptions(
                required("sample.apiAStreamEndpoint"),
                required("sample.apiBStreamEndpoint"),
                required("sample.apiAHttpEndpoint"),
                required("sample.apiBHttpEndpoint"),
                required("sample.missionAHttpEndpoint"),
                required("sample.missionBHttpEndpoint"),
                required("sample.controlDirectory"),
            )
        }
    }
}

private fun ensure(condition: Boolean) {
    if (!condition) {
        throw IllegalStateException("Ensure failed")
    }
}
