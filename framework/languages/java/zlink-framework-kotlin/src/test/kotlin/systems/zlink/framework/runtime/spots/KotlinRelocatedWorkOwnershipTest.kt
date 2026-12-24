package systems.zlink.framework.runtime.spots

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.function.UnaryOperator
import kotlinx.coroutines.future.await
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.actors.ZLinkActor
import systems.zlink.framework.actors.ZLinkActorContext
import systems.zlink.framework.actors.ZLinkActorFactory
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter
import systems.zlink.framework.actors.ZLinkRelocationCancellation
import systems.zlink.framework.kotlin.ZLinkSuspendingEntrySpotActorRequestHandler
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.monitoring.ZLinkListenerKind
import systems.zlink.framework.runtime.InMemoryRelocationStore
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore
import systems.zlink.framework.spots.ZLinkEntrySpot
import systems.zlink.framework.spots.ZLinkEntrySpotContext
import systems.zlink.framework.testsupport.ZLinkStatusAwait

/** Relocation §4.4, §10: a coroutine handler runs each accepted message once, on the owner. */
class KotlinRelocatedWorkOwnershipTest {
    @Test
    @Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun coroutineHandlerRunsOnceOnTheOwner() {
        val locations = ZLinkInMemoryLocationStore()
        val relocations = InMemoryRelocationStore()
        val sourceStore = ZLinkRelocatedWorkFixture.SourceStore(locations, ACTOR)
        val commit = ZLinkRelocatedWorkFixture.TargetCommit(sourceStore::holdReads)
        ZLinkRelocatedWorkFixture.start(
                options("kotlin-source", sourceStore, relocations, null),
                ZLinkFrameworkRuntimeTestAccess.Construction(),
            )
            .use { source ->
                ZLinkRelocatedWorkFixture.serve(source)
                await(source.actorManager().create(ACTOR, "player").submit())
                val endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint()
                ZLinkRelocatedWorkFixture.start(
                        options("kotlin-target", locations, relocations, endpoint),
                        ZLinkFrameworkRuntimeTestAccess.Construction()
                            .aggregateRelocationAuthorityStoreDecorator(
                                UnaryOperator<ZLinkLocationRepository>(commit::hold)
                            ),
                    )
                    .use { target ->
                        try {
                            ZLinkRelocatedWorkFixture.serve(target)
                            await(
                                ZLinkStatusAwait.matching(
                                    source.routeMeshRuntime().observe(MESH, 8)
                                ) {
                                    it.isReady() && it.readyPeerCount() > 0
                                }
                            )
                            val lane =
                                await(
                                    ZLinkFrameworkRuntimeTestAccess.spots(source)
                                        .actorSessions()
                                        .actorRelocationLaneAsync(ACTOR)
                                )
                            val relocation =
                                source.relocate(
                                    ZLinkFrameworkRelocationOptions(
                                        ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                        null,
                                        Duration.ofMinutes(1),
                                    )
                                )
                            await(captured)
                            val held =
                                source
                                    .actorClient()
                                    .requestToActor(ACTOR, Work("held"))
                                    .timeout(ZLinkRelocatedWorkFixture.WAIT)
                                    .submit(String::class.java)
                            await(held.admitted())
                            releaseCapture.complete(null)
                            await(commit.reached)
                            commit.release.complete(null)
                            await(ran)

                            sourceStore.answerReads()
                            await(
                                ZLinkRelocatedWorkFixture.settlements(source)
                                    .closeSourceSettlements()
                            )
                            await(relocation.handle { _, _ -> true })
                            // An open lane finishes before the runs are counted.
                            if (lane.steady()) await(lane.awaitQuiescence())

                            assertEquals(
                                listOf("kotlin-target"),
                                runs.toList(),
                                "each message runs once on its owner",
                            )
                            assertFalse(lane.steady(), "only the owner keeps an open queue")
                        } finally {
                            commit.release.complete(null)
                            sourceStore.releaseReads()
                        }
                    }
            }
    }

    private fun <T> await(stage: CompletionStage<T>): T =
        stage
            .toCompletableFuture()
            .get(ZLinkRelocatedWorkFixture.WAIT.toSeconds(), TimeUnit.SECONDS)

    private fun options(
        name: String,
        locations: ZLinkLocationStore,
        relocations: InMemoryRelocationStore,
        peer: String?,
    ): DefaultZLinkFrameworkOptions {
        val options = DefaultZLinkFrameworkOptions()
        options.addLocationStore(locations)
        options.addRelocationStore(relocations)
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1))
        val mesh = options.addRouteMesh(MESH)
        mesh.listen("tcp://127.0.0.1:0").setRoutingIdPrefix(name)
        if (peer != null) mesh.peerConnections().connect(peer)
        val objects = mesh.objects().server()
        objects.addEntrySpot(Entry::class.java)
        objects.addActorFactory("player", Player::class.java, Factory::class.java) {
            it.preserveStateWith(PlayerState::class.java)
        }
        return options
    }

    data class Work(val item: String = "")

    class Player(private val actorContext: ZLinkActorContext) : ZLinkActor {
        override fun context() = actorContext
    }

    class Factory : ZLinkActorFactory {
        override fun create(context: ZLinkActorContext): CompletionStage<ZLinkActor> =
            CompletableFuture.completedFuture(Player(context))
    }

    class PlayerState : ZLinkActorRelocationAdapter<Player> {
        override fun capture(
            actor: Player,
            cancellation: ZLinkRelocationCancellation,
        ): CompletionStage<ByteArray> {
            captured.complete(null)
            return releaseCapture.thenApply { ByteArray(0) }
        }

        override fun restore(
            actor: Player,
            state: ByteArray,
            cancellation: ZLinkRelocationCancellation,
        ): CompletionStage<Void> = CompletableFuture.completedFuture(null)
    }

    class Entry(private val entryContext: ZLinkEntrySpotContext) : ZLinkEntrySpot<Player> {
        override fun context() = entryContext

        override fun configure() {
            entryContext.handlers().addHandler(WorkHandler::class.java)
        }

        override fun onJoinedActor(actor: Player): CompletionStage<Void> =
            CompletableFuture.completedFuture(null)

        override fun onLeaveActor(actor: Player): CompletionStage<Void> =
            CompletableFuture.completedFuture(null)
    }

    class WorkHandler : ZLinkSuspendingEntrySpotActorRequestHandler<Entry, Player, Work, String> {
        override suspend fun handle(
            entrySpot: Entry,
            actor: Player,
            context: ZLinkMessageContext,
            request: Work,
        ): String {
            val node = entrySpot.context().nodeRid().toString()
            runs.add(NODES.first(node::startsWith))
            // The turn ends in a continuation of the coroutine.
            CompletableFuture.runAsync {}.await()
            ran.complete(null)
            return node
        }
    }

    companion object {
        private const val MESH = "kotlin-relocated-work"
        private const val ACTOR = "kotlin-moving-actor"
        private val NODES = listOf("kotlin-source", "kotlin-target")
        private val captured = CompletableFuture<Void>()
        private val releaseCapture = CompletableFuture<Void>()
        private val ran = CompletableFuture<Void>()
        private val runs = ConcurrentLinkedQueue<String>()
    }
}
