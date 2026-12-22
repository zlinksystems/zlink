/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.perf.comparison

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.contracts.messaging.Message
import systems.zlink.perf.comparison.Comparison.EchoRequest

/** For what must happen. */
private const val ARRIVAL_SECONDS = 5L

class KotlinComparisonAdmissionTest {
    @Test
    fun streamWaitsUntilAdmissionCompletesAndOtherStreamAdvances() = runBlocking {
        val cell = "stream-clientserver-comparison/1024/admission"
        val requests =
            arrayOf(
                Comparison.streamRequest("run", cell, 0, "clock", "AQID"),
                Comparison.streamRequest("run", cell, 1, "clock", "AQID"),
            )
        val sequences = LongArray(2)
        val submitted = AtomicLong()
        val now = AtomicLong(100L)
        val submissions = CopyOnWriteArrayList<FakePending>()
        val bothIssued = CountDownLatch(2)
        val stream1SecondIssued = CountDownLatch(1)
        val stream0SecondIssued = CountDownLatch(1)

        Executors.newSingleThreadExecutor().asCoroutineDispatcher().use { dispatcher ->
            // The latches below block this thread, so the window must run on a separate thread.
            val job =
                async(dispatcher) {
                    withTimeout(20_000) {
                        runWindow(
                            cell,
                            "measured",
                            100L,
                            200L,
                            Duration.ofSeconds(1),
                            requests,
                            sequences,
                            submitted,
                            { body, _ ->
                                val decoded =
                                    Comparison.JSON.readValue(body, EchoRequest::class.java)
                                val sub = FakePending(decoded)
                                submissions.add(sub)
                                bothIssued.countDown()
                                if (decoded.clientId() == 1 && decoded.sequence() == "2") {
                                    stream1SecondIssued.countDown()
                                }
                                if (decoded.clientId() == 0 && decoded.sequence() == "2") {
                                    stream0SecondIssued.countDown()
                                }
                                PendingOperation(sub.admitted, sub.reply)
                            },
                            now::get,
                        )
                    }
                }
            try {
                assertTrue(
                    bothIssued.await(ARRIVAL_SECONDS, TimeUnit.SECONDS),
                    "both streams should submit first",
                )
                val first0 = submissions.first { it.request.clientId() == 0 }
                val first1 = submissions.first { it.request.clientId() == 1 }
                assertFalse(
                    stream0SecondIssued.await(50, TimeUnit.MILLISECONDS),
                    "stream 0 issued before admission completed",
                )
                now.set(120L)
                first1.admitted.complete(null)
                assertTrue(
                    stream1SecondIssued.await(ARRIVAL_SECONDS, TimeUnit.SECONDS),
                    "stream 1 did not advance after admission completed",
                )
                assertFalse(
                    stream0SecondIssued.await(50, TimeUnit.MILLISECONDS),
                    "stream 0 advanced while still waiting on admission",
                )
                now.set(140L)
                first0.admitted.complete(null)
                assertTrue(
                    stream0SecondIssued.await(ARRIVAL_SECONDS, TimeUnit.SECONDS),
                    "stream 0 did not advance after admission completed",
                )
                now.set(200L)
                submissions.forEach { sub ->
                    sub.admitted.complete(null)
                    sub.reply.complete(listOf(encodeReply(sub.request, now.get().toString())))
                }
                val result = job.await()
                assertEquals(4L, submitted.get())
                assertEquals(0L, result.completed)
                assertEquals(4, result.peak)
                assertEquals("4", result.metrics["load.inflight.max"])
                assertTrue((result.metrics["load.inflight.mean"] as Double) > 0.0)
            } finally {
                now.set(200L)
                submissions.forEach { sub ->
                    sub.admitted.complete(null)
                    sub.reply.complete(listOf(encodeReply(sub.request, now.get().toString())))
                }
            }
        }
    }

    @Test
    fun admissionAndReplyFailureStopsWindowWithSingleFailure() {
        val cell = "stream-clientserver-comparison/1024/failure"
        val requests = arrayOf(Comparison.streamRequest("run", cell, 0, "clock", "AQID"))
        val sequences = LongArray(1)
        val submitted = AtomicLong()
        val admissionError = IllegalStateException("admission boom")
        val replyError = IllegalStateException("reply boom")

        val thrown =
            assertThrows(IllegalStateException::class.java) {
                runBlocking {
                    runWindow(
                        cell,
                        "measured",
                        100L,
                        200L,
                        Duration.ofSeconds(1),
                        requests,
                        sequences,
                        submitted,
                        { body, _ ->
                            val decoded = Comparison.JSON.readValue(body, EchoRequest::class.java)
                            FakePending(decoded).run {
                                admitted.completeExceptionally(admissionError)
                                reply.completeExceptionally(replyError)
                                PendingOperation(admitted, reply)
                            }
                        },
                        { 110L },
                    )
                }
            }
        assertSame(replyError, thrown)
        assertEquals(1L, submitted.get())
    }

    @Test
    fun everyStreamSubmitsWhenSendAdmitsImmediately() = runBlocking {
        val cell = "stream-clientserver-comparison/1024/send-fairness"
        val streams = 1_000
        val requests =
            Array(streams) { stream ->
                Comparison.streamRequest("run", cell, stream, "clock", "AQID")
            }
        val sequences = LongArray(streams)
        val submitted = AtomicLong()
        val admitted = CompletableFuture.completedFuture<Void>(null)
        val start = System.nanoTime()
        val end = start + Duration.ofSeconds(ARRIVAL_SECONDS).toNanos()
        withTimeout(10_000) {
            runWindow(
                cell,
                "measured",
                start,
                end,
                Duration.ofSeconds(5),
                requests,
                sequences,
                submitted,
                { _, _ -> PendingOperation(admitted, null) },
                untilEveryStreamSubmits(sequences, end, 1),
            )
        }
        val zeroStreams = sequences.count { it == 0L }
        assertEquals(0, zeroStreams) { "$zeroStreams of $streams streams never submitted" }
    }

    @Test
    fun sendSubmitsAllStreamsOnSingleCallerThread() = runBlocking {
        val cell = "stream-clientserver-comparison/1024/send-single-thread"
        val streams = 1_000
        val requests =
            Array(streams) { stream ->
                Comparison.streamRequest("run", cell, stream, "clock", "AQID")
            }
        val sequences = LongArray(streams)
        val submitted = AtomicLong()
        val admitted = CompletableFuture.completedFuture<Void>(null)
        val threads = ConcurrentHashMap.newKeySet<Thread>()
        val start = System.nanoTime()
        val end = start + Duration.ofSeconds(ARRIVAL_SECONDS).toNanos()
        Executors.newSingleThreadExecutor().asCoroutineDispatcher().use { dispatcher ->
            val callerThread = withContext(dispatcher) { Thread.currentThread() }
            withContext(dispatcher) {
                withTimeout(10_000) {
                    runWindow(
                        cell,
                        "measured",
                        start,
                        end,
                        Duration.ofSeconds(5),
                        requests,
                        sequences,
                        submitted,
                        { _, _ ->
                            threads.add(Thread.currentThread())
                            PendingOperation(admitted, null)
                        },
                        // Twice, so a stream that resumed after its first send is seen too.
                        untilEveryStreamSubmits(sequences, end, 2),
                    )
                }
            }
            assertTrue(submitted.get() > 0L, "expected at least one submission")
            assertEquals(setOf(callerThread), threads)
        }
    }

    @Test
    fun everyStreamSubmitsWhenRequestCompletesImmediately() = runBlocking {
        val cell = "stream-clientserver-comparison/1024/request-fairness"
        val streams = 1_000
        val requests =
            Array(streams) { stream ->
                Comparison.streamRequest("run", cell, stream, "clock", "AQID")
            }
        val sequences = LongArray(streams)
        val submitted = AtomicLong()
        val admitted = CompletableFuture.completedFuture<Void>(null)
        val start = System.nanoTime()
        val end = start + Duration.ofSeconds(ARRIVAL_SECONDS).toNanos()
        Executors.newSingleThreadExecutor().asCoroutineDispatcher().use { dispatcher ->
            withContext(dispatcher) {
                withTimeout(10_000) {
                    runWindow(
                        cell,
                        "measured",
                        start,
                        end,
                        Duration.ofSeconds(5),
                        requests,
                        sequences,
                        submitted,
                        { body, _ ->
                            val decoded = Comparison.JSON.readValue(body, EchoRequest::class.java)
                            PendingOperation(
                                admitted,
                                CompletableFuture.completedFuture(
                                    listOf(encodeReply(decoded, "123"))
                                ),
                            )
                        },
                        untilEveryStreamSubmits(sequences, end, 1),
                    )
                }
            }
        }
        val zeroStreams = sequences.count { it == 0L }
        assertEquals(0, zeroStreams) { "$zeroStreams of $streams streams never submitted" }
    }

    /** A clock that ends the window as soon as every stream has submitted [times] times. */
    private fun untilEveryStreamSubmits(sequences: LongArray, end: Long, times: Long): () -> Long =
        {
            if (sequences.all { it >= times }) end else System.nanoTime()
        }

    private fun encodeReply(request: EchoRequest, ticks: String): Message =
        Message.from(Comparison.JSON.writeValueAsBytes(request.reply(ticks, "test-clock")))

    private class FakePending(val request: EchoRequest) {
        val admitted = CompletableFuture<Void>()
        val reply = CompletableFuture<List<Message>>()
    }
}
