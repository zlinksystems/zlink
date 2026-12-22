package systems.zlink.framework.perf.servers.channel

import java.net.URI
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import systems.zlink.framework.channels.ZLinkRouteClient
import systems.zlink.framework.kotlin.kotlin
import systems.zlink.framework.kotlin.requestToChannel
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime
import systems.zlink.framework.perf.CompletionLoop
import systems.zlink.framework.perf.Evidence
import systems.zlink.framework.perf.Measurement
import systems.zlink.framework.perf.ObjectsReadiness
import systems.zlink.framework.perf.PayloadPattern
import systems.zlink.framework.perf.PerfClock
import systems.zlink.framework.perf.PerfEchoReply
import systems.zlink.framework.perf.PerfEchoRequest
import systems.zlink.framework.perf.Polling
import systems.zlink.framework.perf.RoleConfig
import systems.zlink.framework.perf.ServerApplication
import systems.zlink.framework.perf.Streams
import systems.zlink.framework.perf.kotlin.completionStage

internal class KotlinChannelEchoOnlyScenario(
    private val config: RoleConfig,
    private val measurement: Measurement,
    private val client: ZLinkRouteClient,
    private val meshRuntime: ZLinkRouteMeshRuntime,
    private val channelRuntime: ZLinkClientServerRuntime,
    private val readiness: ObjectsReadiness,
) {
    private val comparison = isComparisonCell(config)
    private lateinit var sequences: AtomicLongArray
    private var comparisonRequests: Array<PerfEchoRequest> = emptyArray()

    companion object {
        private fun isComparisonCell(config: RoleConfig) =
            config.scenario() == "stream-clientserver-comparison"

        fun run(config: RoleConfig) {
            require(config.role() == "channel")
            val app =
                ServerApplication.create(config)
                    .configure { options ->
                        options.enableKotlinPerfHandlers(isComparisonCell(config))
                        if (config.topology() == "routemesh") {
                            val mesh = ServerApplication.routeMesh(options, config, "perf-channel")
                            if (config.source()) {
                                mesh.channelName(config.channelName()).client()
                                mesh.peerConnections().connect(config.peerEndpoint())
                            } else {
                                mesh
                                    .channelName(config.channelName())
                                    .server()
                                    .addHandlerGroup(BASELINE_GROUP)
                            }
                        } else {
                            val channel = options.addClientServerChannel(config.channelName())
                            if (config.source()) channel.client().connect(config.peerEndpoint())
                            else
                                channel
                                    .server()
                                    .listen(URI.create(config.listenerEndpoint()).port)
                                    .addHandlerGroup(
                                        if (
                                            config.scenario() == "stream-clientserver-comparison" &&
                                                config.mode() == "send"
                                        )
                                            COMPARISON_SEND_GROUP
                                        else BASELINE_GROUP
                                    )
                        }
                    }
                    .bean(KotlinChannelEchoHandler::class.java)
                    .bean(KotlinChannelSendHandler::class.java)
            if (config.source()) {
                app.bean(ObjectsReadiness::class.java) {
                    ObjectsReadiness(false, "The Channel target probe has not completed.")
                }
                app.bean(KotlinChannelEchoOnlyScenario::class.java)
                    .workload(
                        KotlinChannelEchoOnlyScenario::class.java,
                        KotlinChannelEchoOnlyScenario::run,
                    )
            }
            val context = app.start()
            if (config.source())
                context
                    .getBean(KotlinChannelEchoOnlyScenario::class.java)
                    .prepare()
                    .exceptionally { error ->
                        app.measurement().recordDiagnostic(error)
                        null
                    }
        }
    }

    fun prepare(): CompletionStage<Void> = completionStage {
        var channelTargetStatus: Any? = null
        Polling.until(
                {
                    if (config.topology() == "routemesh") {
                        val status = meshRuntime.snapshot(config.meshName())
                        val channel =
                            status.channels().firstOrNull {
                                it.channelName() == config.channelName()
                            }
                        if (
                            status.isReady() &&
                                channel != null &&
                                channel.isReady() &&
                                channel.readyTargetCount() > 0
                        ) {
                            channelTargetStatus = channel
                            true
                        } else false
                    } else {
                        val status = channelRuntime.snapshot(config.channelName())
                        if (status.isReady() && status.readyTargetCount() > 0) {
                            channelTargetStatus = status
                            true
                        } else false
                    }
                },
                5,
                config.workload().setupTimeoutMs().toLong(),
            )
            .await()
        sequences = AtomicLongArray(config.workload().logicalStreams())
        if (comparison) {
            comparisonRequests =
                Array(config.workload().logicalStreams()) { stream ->
                    measurement.request(stream, 0, false)
                }
        }
        val request = measurement.request(0, sequences.incrementAndGet(0), true)
        if (comparison && config.mode() == "send") {
            client.kotlin().sendToChannel(config.channelName(), request).await()
            measurement.setupEvidence(
                listOf(
                    Evidence.of(
                        "sendAdmission",
                        "Kotlin route sendToChannel().await",
                        request.correlationId(),
                    )
                )
            )
        } else {
            val reply =
                client
                    .kotlin()
                    .requestToChannel<PerfEchoReply>(config.channelName(), request)
                    .timeout(measurement.callTimeout())
                    .await()
            PayloadPattern.validateIdentity(request, reply)
            measurement.pattern().validate(reply.payload())
            measurement.setupEvidence(
                listOf(
                    Evidence.of(
                        "typedProbeEcho",
                        "Kotlin route requestToChannel<PerfEchoReply>().await",
                        mapOf(
                            "correlationId" to request.correlationId(),
                            "receivedTicks" to reply.receivedTicks(),
                            "clockDomainId" to reply.clockDomainId(),
                        ),
                    )
                )
            )
        }
        readiness.set(
            true,
            "",
            listOf(
                Evidence.of(
                    "channelTarget",
                    if (config.topology() == "routemesh") "ZLinkRouteMeshRuntime.snapshot"
                    else "ZLinkClientServerRuntime.snapshot",
                    checkNotNull(channelTargetStatus),
                )
            ),
        )
    }

    fun run(): CompletionStage<Void> {
        val phase = measurement.phase()
        val resetSeq = measurement.resetSeq()
        comparisonRequests.forEach { it.updatePhase(phase, resetSeq) }
        return when {
            comparison && config.mode() == "send" -> runSends()
            comparison -> runRequests()
            else -> Streams.launchRequests(config, measurement, this::issue)
        }
    }

    private fun issue(stream: Int): Optional<CompletionLoop.Iteration<PerfEchoReply>> {
        if (!measurement.canIssue()) return Optional.empty()
        val sequence = sequences.incrementAndGet(stream)
        val request = measurement.request(stream, sequence, false)
        val started = measurement.beginOperation("request")
        if (started < 0) return Optional.empty()
        val sent = request.withSentTicks(started)
        val expectedSequence = sent.sequence()
        val expectedCorrelationId = sent.correlationId()
        val call: CompletionStage<PerfEchoReply> =
            try {
                client
                    .kotlin()
                    .requestToChannel<PerfEchoReply>(config.channelName(), sent)
                    .timeout(measurement.callTimeout())
                    .submit()
            } catch (error: RuntimeException) {
                CompletableFuture.failedFuture(error)
            }
        return Optional.of(
            CompletionLoop.Iteration(call) { reply, error ->
                if (error == null) {
                    try {
                        PayloadPattern.validateIdentity(
                            sent,
                            reply,
                            expectedSequence,
                            expectedCorrelationId,
                        )
                        measurement.pattern().validate(reply.payload())
                        measurement.completeOperation(started)
                    } catch (invalid: RuntimeException) {
                        measurement.completeOperation(started, invalid)
                    }
                } else measurement.completeOperation(started, error)
            }
        )
    }

    // Both comparison modes issue every stream on one thread, like the single comparison dispatcher of
    // the binding KotlinComparison.kt. With two CPUs per process, Dispatchers.IO workers would take the
    // cores from the native I/O thread and the completion poller on this side only.
    private suspend fun issueStreams(issue: suspend (Int) -> Unit) {
        Executors.newSingleThreadExecutor { runnable ->
                Thread(runnable, "perf-kotlin-issuer").apply { isDaemon = true }
            }
            .asCoroutineDispatcher()
            .use { dispatcher ->
                withContext(dispatcher) {
                    repeat(config.workload().logicalStreams()) { stream ->
                        launch { issue(stream) }
                    }
                }
            }
    }

    // Matches binding KotlinComparison.kt request path: reply.whenComplete validates/accounts, the
    // issuing coroutine awaits admitted + yields.
    private fun runRequests(): CompletionStage<Void> = completionStage {
        val remaining = AtomicInteger(1)
        val done = CompletableDeferred<Unit>()
        val firstFailure = AtomicReference<Throwable?>(null)
        val endTicks = measurement.endTicks()
        fun recordFailure(error: Throwable) {
            if (firstFailure.compareAndSet(null, error)) {
                done.completeExceptionally(error)
            }
        }
        issueStreams { stream ->
            while (PerfClock.now() < endTicks && firstFailure.get() == null) {
                val issued = PerfClock.now()
                val sequence = sequences.incrementAndGet(stream)
                val request = comparisonRequests[stream]
                val started = measurement.beginOperation("request", issued)
                if (started < 0) break
                request.updateOperation(sequence, started)
                // Capture per-operation identity before admission can release the reused request DTO.
                val expectedSequence = request.sequence()
                val expectedCorrelationId = request.correlationId()
                val stage =
                    try {
                        client
                            .kotlin()
                            .requestToChannel<PerfEchoReply>(
                                config.channelName(),
                                request,
                            )
                            .timeout(measurement.callTimeoutFrom(started))
                            .submit()
                    } catch (error: RuntimeException) {
                        measurement.completeOperation(
                            started,
                            error,
                            PerfClock.now(),
                        )
                        yield()
                        continue
                    }
                remaining.incrementAndGet()
                stage.whenComplete { reply, error ->
                    try {
                        if (error == null) {
                            try {
                                PayloadPattern.validateIdentity(
                                    request,
                                    reply,
                                    expectedSequence,
                                    expectedCorrelationId,
                                )
                                measurement.pattern().validate(reply.payload())
                                measurement.completeOperation(
                                    started,
                                    null,
                                    PerfClock.now(),
                                )
                            } catch (invalid: RuntimeException) {
                                measurement.completeOperation(
                                    started,
                                    invalid,
                                    PerfClock.now(),
                                )
                            }
                        } else {
                            measurement.completeOperation(
                                started,
                                error,
                                PerfClock.now(),
                            )
                        }
                    } catch (failure: Throwable) {
                        recordFailure(failure)
                    } finally {
                        if (remaining.decrementAndGet() == 0) {
                            done.complete(Unit)
                        }
                    }
                }
                stage.admitted().handle { _, _ -> null }.await()
                // Release the issuing thread when admission finishes inline so other streams run.
                yield()
            }
        }
        if (remaining.decrementAndGet() > 0) {
            done.await()
        }
        firstFailure.get()?.let { throw it }
        measurement.operationsDrained().await()
    }

    private fun runSends(): CompletionStage<Void> = completionStage {
        val endTicks = measurement.endTicks()
        issueStreams { stream ->
            while (PerfClock.now() < endTicks) {
                val issued = PerfClock.now()
                val sequence = sequences.incrementAndGet(stream)
                val request = comparisonRequests[stream]
                val started = measurement.beginOperation("send", issued)
                if (started < 0) break
                try {
                    request.updateOperation(sequence, started)
                    client.kotlin().sendToChannel(config.channelName(), request).await()
                    measurement.completeOperation(started, null, PerfClock.now())
                } catch (error: Exception) {
                    measurement.completeOperation(started, error, PerfClock.now())
                    if (error is CancellationException) throw error
                }
                // Release the issuing thread when admission finishes inline so other streams run.
                yield()
            }
        }
    }
}
