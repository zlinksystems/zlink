package systems.zlink.framework.perf.servers.channel

import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Flow
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.locks.LockSupport
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.contracts.core.RoutingId
import systems.zlink.framework.channels.ZLinkRequestCall
import systems.zlink.framework.channels.ZLinkRequestStage
import systems.zlink.framework.channels.ZLinkRouteClient
import systems.zlink.framework.channels.ZLinkSendCall
import systems.zlink.framework.monitoring.ZLinkClientServerRole
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime
import systems.zlink.framework.monitoring.ZLinkClientServerStatus
import systems.zlink.framework.monitoring.ZLinkObservedStatus
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime
import systems.zlink.framework.monitoring.ZLinkTopologyState
import systems.zlink.framework.perf.DecimalText
import systems.zlink.framework.perf.Measurement
import systems.zlink.framework.perf.ObjectsReadiness
import systems.zlink.framework.perf.PerfClock
import systems.zlink.framework.perf.PerfEchoReply
import systems.zlink.framework.perf.PerfEchoRequest
import systems.zlink.framework.perf.PerfTriggerRequest
import systems.zlink.framework.perf.ResetRequest
import systems.zlink.framework.perf.RoleConfig
import systems.zlink.framework.spots.ZLinkSpotRequestCall
import systems.zlink.framework.spots.ZLinkSpotSendCall

class KotlinChannelEchoOnlyScenarioTest {
    @Test
    fun targetDispatcherRunsOnTheDeliveringThreadForComparisonAndIoOtherwise() {
        assertSame(Dispatchers.Unconfined, kotlinPerfHandlerDispatcher(true))
        assertSame(Dispatchers.IO, kotlinPerfHandlerDispatcher(false))
    }

    @Test
    fun comparisonOutOfOrderRepliesValidateCapturedIdentity() {
        val config = comparisonConfig(0.5)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val firstAdmitted = CompletableFuture<Void>()
        val secondAdmitted = CompletableFuture<Void>()
        val firstReply = CompletableFuture<PerfEchoReply>()
        val secondReply = CompletableFuture<PerfEchoReply>()
        val firstIssued = CountDownLatch(1)
        val secondIssued = CountDownLatch(1)
        client.onSubmit = { callIndex, _ ->
            if (callIndex == 1) {
                firstIssued.countDown()
                TestRequestStage(firstAdmitted, firstReply)
            } else {
                secondIssued.countDown()
                TestRequestStage(secondAdmitted, secondReply)
            }
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        try {
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "first request was not issued")
            firstAdmitted.complete(null)
            assertTrue(
                secondIssued.await(200, TimeUnit.MILLISECONDS),
                "comparison stream waited for reply before issuing second request",
            )
            val first = client.captured[1]
            val second = client.captured[2]
            // Complete out of order after the reused DTO has already moved to the second sequence.
            secondReply.complete(replyFor(second, second.sequence, second.correlationId))
            firstReply.complete(replyFor(first, first.sequence, first.correlationId))
        } finally {
            // Release after the window so that a failed assertion above is not followed by new requests.
            waitUntilPast(measurement.endTicks())
            firstAdmitted.complete(null)
            secondAdmitted.complete(null)
            if (client.captured.size > 1) {
                val first = client.captured[1]
                firstReply.complete(replyFor(first, first.sequence, first.correlationId))
            }
            if (client.captured.size > 2) {
                val second = client.captured[2]
                secondReply.complete(replyFor(second, second.sequence, second.correlationId))
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        }

        val snapshot = measurement.snapshot(null)
        assertFalse(measurement.hasErrors()) { "unexpected errors: ${measurement.errorEvidence()}" }
        assertEquals("2", snapshot.metrics["messages.completed"])
        assertEquals("0", snapshot.metrics["messages.failed"])
    }

    @Test
    fun comparisonWrongSequenceReplyCountsAsFailure() {
        val config = comparisonConfig(0.5)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val admitted = CompletableFuture<Void>()
        val reply = CompletableFuture<PerfEchoReply>()
        val issued = CountDownLatch(1)
        client.onSubmit = { _, _ ->
            issued.countDown()
            TestRequestStage(admitted, reply)
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "first request was not issued")
            val first = client.captured[1]
            reply.complete(replyFor(first, "999", first.correlationId))
            // The admission stays pending, so the stream issues nothing more in the window.
            waitUntilPast(measurement.endTicks())
        } finally {
            admitted.complete(null)
            if (!reply.isDone && client.captured.size > 1) {
                val first = client.captured[1]
                reply.complete(replyFor(first, "999", first.correlationId))
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        }

        val snapshot = measurement.snapshot(null)
        assertTrue(measurement.hasErrors(), "wrong-sequence reply was not counted as failure")
        assertEquals("1", snapshot.metrics["messages.failed"])
        assertEquals("0", snapshot.metrics["messages.completed"])
    }

    @Test
    fun comparisonWarmupWaitsForRemainingRepliesBeforeReset() {
        val config = comparisonConfig(0.05)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val admitted = CompletableFuture<Void>()
        val reply = CompletableFuture<PerfEchoReply>()
        val issued = CountDownLatch(1)
        client.onSubmit = { _, _ ->
            issued.countDown()
            TestRequestStage(admitted, reply)
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "warmup request was not issued")
            waitUntilPast(measurement.endTicks())
            assertFalse(
                measurement.phaseTask().isDone,
                "warmup finished while an echo reply was still pending",
            )
            assertFalse(
                measurement
                    .reset(
                        ResetRequest(measurement.config().runId(), measurement.config().cellId(), "1"),
                        null,
                    )
                    .ok(),
                "reset succeeded while warmup reply was still pending",
            )
        } finally {
            admitted.complete(null)
            if (client.captured.size > 1) {
                val first = client.captured[1]
                reply.complete(replyFor(first, first.sequence, first.correlationId))
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        }

        assertTrue(
            measurement
                .reset(
                    ResetRequest(measurement.config().runId(), measurement.config().cellId(), "1"),
                    null,
                )
                .ok()
        )
    }

    @Test
    fun comparisonSendEveryStreamSubmitsWhenCompletedImmediately() {
        val streams = 1_000
        val config = comparisonConfig(0.5, mode = "send", streams = streams)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val counts = AtomicLongArray(streams)
        val completed = CompletableFuture.completedFuture<Void>(null)
        client.onSend = { request ->
            counts.incrementAndGet(request.clientId)
            completed
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        measurement.phaseTask().get(10, TimeUnit.SECONDS)

        var zeroStreams = 0
        for (stream in 0 until streams) {
            if (counts.get(stream) == 0L) zeroStreams++
        }
        assertEquals(0, zeroStreams) { "$zeroStreams of $streams streams never submitted" }
    }

    @Test
    fun comparisonSendIssuesEveryStreamOnOneThread() {
        val streams = 200
        val config = comparisonConfig(0.3, mode = "send", streams = streams)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val submitThreads = ConcurrentHashMap.newKeySet<Long>()
        val counts = AtomicLongArray(streams)
        val admission = Executors.newSingleThreadExecutor()
        client.onSend = { request ->
            submitThreads.add(Thread.currentThread().threadId())
            counts.incrementAndGet(request.clientId)
            // Admitted later on another thread, so every stream suspends and resumes.
            CompletableFuture<Void>().also { admitted ->
                admission.execute { admitted.complete(null) }
            }
        }

        try {
            assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        } finally {
            admission.shutdownNow()
        }

        assertEquals(1, submitThreads.size, "sends submitted on several threads: $submitThreads")
        assertTrue((0 until streams).all { counts.get(it) > 1 }, "a stream did not resume")
        assertFalse(measurement.hasErrors()) { "unexpected errors: ${measurement.errorEvidence()}" }
    }

    @Test
    fun comparisonRequestEveryStreamSubmitsWhenCompletedImmediately() {
        val streams = 1_000
        val config = comparisonConfig(0.5, mode = "request", streams = streams)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient().apply { recordCaptured = false }
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val counts = AtomicLongArray(streams)
        val admitted = CompletableFuture.completedFuture<Void>(null)
        client.onSubmit = { _, request ->
            counts.incrementAndGet(request.clientId)
            TestRequestStage(
                admitted,
                CompletableFuture.completedFuture(
                    replyFor(request, request.sequence, request.correlationId)
                ),
            )
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        measurement.phaseTask().get(5, TimeUnit.SECONDS)

        var zeroStreams = 0
        for (stream in 0 until streams) {
            if (counts.get(stream) == 0L) zeroStreams++
        }
        assertEquals(0, zeroStreams) { "$zeroStreams of $streams streams never submitted" }
    }

    @Test
    fun comparisonRequestCountsInReplyWhenCompleteOnSingleThreadDispatcher() {
        val config = comparisonConfig(0.05, mode = "request", streams = 4)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val submitThreads = ConcurrentHashMap.newKeySet<Long>()
        val submitThreadNames = ConcurrentHashMap.newKeySet<String>()
        val accountingThreads = ConcurrentHashMap.newKeySet<Long>()
        val probeCalls = AtomicInteger()
        val completionWorker = Executors.newSingleThreadExecutor()
        val completionThreadId = AtomicLong(-1L)
        completionWorker
            .submit { completionThreadId.set(Thread.currentThread().threadId()) }
            .get(2, TimeUnit.SECONDS)
        val probe = ThreadProbeException(accountingThreads, probeCalls)
        val firstIssued = CountDownLatch(1)
        client.onSubmit = { _, _ ->
            submitThreads.add(Thread.currentThread().threadId())
            submitThreadNames.add(Thread.currentThread().name)
            val admitted = CompletableFuture<Void>()
            val reply = CompletableFuture<PerfEchoReply>()
            val listenerAttached = CountDownLatch(1)
            val stage = TestRequestStage(admitted, reply, listenerAttached)
            firstIssued.countDown()
            completionWorker.execute {
                // Ensure reply.whenComplete is registered before completing so the callback runs
                // on completionWorker rather than synchronously on the submitting thread.
                listenerAttached.await(2, TimeUnit.SECONDS)
                reply.completeExceptionally(probe)
                admitted.complete(null)
            }
            stage
        }

        try {
            assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
            assertTrue(firstIssued.await(2, TimeUnit.SECONDS), "request was not issued")
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        } finally {
            completionWorker.shutdownNow()
        }

        assertTrue(probeCalls.get() > 0, "probe error was never classified")
        assertEquals(
            1,
            submitThreads.size,
            "requests submitted on multiple threads: $submitThreads",
        )
        assertFalse(
            submitThreadNames.any { it.startsWith("perf-request-slots") },
            "Kotlin comparison request reused Java CompletionLoop.runSlots: $submitThreadNames",
        )
        assertEquals(
            setOf(completionThreadId.get()),
            accountingThreads,
            "Kotlin request accounting did not run in reply.whenComplete on completion thread: $accountingThreads",
        )
    }

    @Test
    fun comparisonRequestTimeoutMatchesSection52Deadline() {
        val config = comparisonConfig(0.05)
        val measurement = Measurement(config, true)
        val client = FakeRouteClient()
        val scenario = createScenario(config, measurement, client)
        scenario.prepare().toCompletableFuture().get(5, TimeUnit.SECONDS)

        val admitted = CompletableFuture<Void>()
        val reply = CompletableFuture<PerfEchoReply>()
        val issued = CountDownLatch(1)
        client.onSubmit = { _, _ ->
            issued.countDown()
            TestRequestStage(admitted, reply)
        }

        assertTrue(measurement.start(trigger(measurement, "warmup", "0"), scenario::run).accepted())
        try {
            assertTrue(issued.await(2, TimeUnit.SECONDS), "request was not issued")
            waitUntilPast(measurement.endTicks())
        } finally {
            admitted.complete(null)
            if (client.captured.size > 1) {
                val first = client.captured[1]
                reply.complete(replyFor(first, first.sequence, first.correlationId))
            }
            measurement.phaseTask().get(5, TimeUnit.SECONDS)
        }

        assertTrue(client.capturedTimeouts.isNotEmpty(), "request timeout was not recorded")
        val first = client.captured[1]
        val issuedTicks = first.sentTicks.toLong()
        val deadlineTicks =
            measurement.endTicks() +
                TimeUnit.MILLISECONDS.toNanos(config.workload().drainTimeoutMs().toLong())
        val expectedNs = maxOf(1L, deadlineTicks - issuedTicks)
        assertEquals(Duration.ofNanos(expectedNs), client.capturedTimeouts.first())
    }

    private fun waitUntilPast(endTicks: Long) {
        while (true) {
            val remaining = endTicks - PerfClock.now()
            if (remaining <= 0) return
            LockSupport.parkNanos(remaining)
        }
    }

    private fun comparisonConfig(
        seconds: Double,
        mode: String = "request",
        streams: Int = 1,
    ) =
        RoleConfig(
            "run",
            "stream-clientserver-comparison/1024/test",
            "a".repeat(64),
            "kotlin",
            "channel",
            0,
            "stream-clientserver-comparison",
            mode,
            "ordinary",
            "clientserver",
            "ch",
            null,
            emptyMap(),
            "tcp://127.0.0.1:1",
            "",
            "",
            true,
            "None",
            true,
            null,
            emptyList(),
            emptyList(),
            null,
            null,
            null,
            "Immediate",
            RoleConfig.Workload(
                1024,
                seconds,
                seconds,
                null,
                streams,
                1,
                null,
                5000,
                5000,
                5000,
                5000,
            ),
            null,
            emptyMap(),
        )

    private fun trigger(measurement: Measurement, phase: String, seq: String) =
        PerfTriggerRequest(measurement.config().runId(), measurement.config().cellId(), seq, phase)

    private fun createScenario(
        config: RoleConfig,
        measurement: Measurement,
        client: FakeRouteClient,
    ): KotlinChannelEchoOnlyScenario {
        val runtime =
            object : ZLinkClientServerRuntime {
                override fun snapshot(channelName: String) =
                    ZLinkClientServerStatus(
                        channelName,
                        ZLinkClientServerRole.CLIENT,
                        ZLinkTopologyState.READY,
                        true,
                        1,
                        emptyList(),
                        1L,
                        Instant.EPOCH,
                    )

                override fun observe(
                    channelName: String,
                    capacity: Int,
                ): Flow.Publisher<ZLinkObservedStatus<ZLinkClientServerStatus>> =
                    Flow.Publisher { _ -> }

                override fun isReady(channelName: String) = true
            }
        val mesh =
            object : ZLinkRouteMeshRuntime {
                override fun snapshot(meshName: String) = error("unused")

                override fun observe(meshName: String, capacity: Int) = error("unused")

                override fun isReady(meshName: String) = error("unused")
            }
        return KotlinChannelEchoOnlyScenario(
            config,
            measurement,
            client,
            mesh,
            runtime,
            ObjectsReadiness(false, "pending"),
        )
    }

    private data class CapturedRequest(
        val runId: String,
        val cellId: String,
        val resetSeq: String,
        val phase: String,
        val clientId: Int,
        val sequence: String,
        val correlationId: String,
        val sentTicks: String,
        val payload: String,
    ) {
        companion object {
            fun from(request: PerfEchoRequest) =
                CapturedRequest(
                    request.runId(),
                    request.cellId(),
                    request.resetSeq(),
                    request.phase(),
                    request.clientId(),
                    request.sequence(),
                    request.correlationId(),
                    request.sentTicks(),
                    request.payload(),
                )
        }
    }

    private class ThreadProbeException(
        private val threads: MutableSet<Long>,
        private val calls: AtomicInteger,
    ) : RuntimeException("thread-probe") {
        override val message: String
            get() {
                // CompletableFuture.wrapInCompletionException calls toString()->getMessage() on the
                // completing thread; only record the thread that actually classifies the error.
                val inRecordError =
                    WALKER.walk { frames ->
                        frames.anyMatch {
                            it.className == Measurement::class.java.name &&
                                it.methodName == "recordError"
                        }
                    }
                if (inRecordError) {
                    calls.incrementAndGet()
                    threads.add(Thread.currentThread().threadId())
                }
                return "thread-probe"
            }

        companion object {
            private val WALKER: StackWalker = StackWalker.getInstance()
        }
    }

    private class TestRequestStage<T>(
        private val admitted: CompletableFuture<Void>,
        reply: CompletableFuture<T>,
        private val onWhenCompleteRegistered: CountDownLatch? = null,
    ) : CompletableFuture<T>(), ZLinkRequestStage<T> {
        init {
            reply.whenComplete { value, error ->
                if (error == null) complete(value) else completeExceptionally(error)
            }
        }

        override fun whenComplete(
            action: java.util.function.BiConsumer<in T, in Throwable>
        ): CompletableFuture<T> {
            val registered = super.whenComplete(action)
            onWhenCompleteRegistered?.countDown()
            return registered
        }

        override fun admitted(): CompletionStage<Void> = admitted
    }

    private class FakeRouteClient : ZLinkRouteClient {
        val captured = CopyOnWriteArrayList<CapturedRequest>()
        val capturedTimeouts = CopyOnWriteArrayList<Duration>()
        @Volatile var recordCaptured: Boolean = true
        @Volatile var onSend: ((CapturedRequest) -> CompletionStage<Void>)? = null
        @Volatile var onSubmit: ((Int, CapturedRequest) -> TestRequestStage<PerfEchoReply>)? = null

        override fun sendToChannel(channelName: String, message: Any): ZLinkSendCall {
            val snapshot = CapturedRequest.from(message as PerfEchoRequest)
            return object : ZLinkSendCall {
                override fun submit(): CompletionStage<Void> {
                    val handler = onSend
                    return if (handler == null) CompletableFuture.completedFuture(null)
                    else handler(snapshot)
                }
            }
        }

        override fun requestToChannel(channelName: String, request: Any): ZLinkRequestCall {
            // Mirror ZLinkChannelCalls: snapshot the mutable DTO before submit returns.
            val snapshot = CapturedRequest.from(request as PerfEchoRequest)
            val index =
                if (recordCaptured) {
                    val next = captured.size
                    captured.add(snapshot)
                    next
                } else {
                    -1
                }
            return object : ZLinkRequestCall {
                override fun timeout(timeout: Duration): ZLinkRequestCall {
                    if (index > 0) {
                        capturedTimeouts.add(timeout)
                    }
                    return this
                }

                @Suppress("UNCHECKED_CAST")
                override fun <TReply : Any> submit(
                    replyType: Class<TReply>
                ): ZLinkRequestStage<TReply> {
                    if (index == 0 || (index < 0 && onSubmit == null)) {
                        return TestRequestStage(
                            CompletableFuture.completedFuture(null),
                            CompletableFuture.completedFuture(
                                replyFor(snapshot, snapshot.sequence, snapshot.correlationId)
                            ),
                        )
                            as ZLinkRequestStage<TReply>
                    }
                    return checkNotNull(onSubmit)(index, snapshot) as ZLinkRequestStage<TReply>
                }

                override fun <TReply : Any> yield(
                    replyType: Class<TReply>
                ): CompletionStage<TReply> = error("unused")
            }
        }

        override fun sendToNode(
            meshName: String,
            target: RoutingId,
            message: Any,
        ): ZLinkSendCall = error("unused")

        override fun sendToSpot(spotId: String, message: Any): ZLinkSpotSendCall = error("unused")

        override fun requestToNode(
            meshName: String,
            target: RoutingId,
            request: Any,
        ): ZLinkRequestCall = error("unused")

        override fun requestToSpot(spotId: String, request: Any): ZLinkSpotRequestCall =
            error("unused")
    }

    companion object {
        private fun replyFor(request: CapturedRequest, sequence: String, correlationId: String) =
            PerfEchoReply(
                request.runId,
                request.cellId,
                request.resetSeq,
                request.phase,
                request.clientId,
                sequence,
                correlationId,
                DecimalText.of(PerfClock.now()),
                PerfClock.DOMAIN,
                request.payload,
            )
    }
}
