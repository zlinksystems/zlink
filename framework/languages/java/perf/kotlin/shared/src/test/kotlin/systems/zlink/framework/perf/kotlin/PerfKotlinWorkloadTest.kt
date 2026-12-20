package systems.zlink.framework.perf.kotlin

import java.util.concurrent.atomic.AtomicIntegerArray
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import systems.zlink.framework.perf.PerfEchoRequest
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer

class PerfKotlinWorkloadTest {
    @Test
    fun comparisonRequestRetainsJsonAcrossPhases() {
        val serializer = ZLinkJsonMessageSerializer()
        val payload = java.util.Base64.getEncoder().encodeToString(ByteArray(1024))
        val reused =
            PerfEchoRequest(
                "run",
                "cell",
                "0",
                "warmup",
                3,
                "0",
                "cell/warmup/3/0",
                "0",
                "clock",
                null,
                null,
                payload,
            )
        for ((index, phase) in listOf("warmup", "measured").withIndex()) {
            val reset = index.toString()
            val sequence = (7 + index).toString()
            val ticks = 101L * (index + 1)
            val correlation = "cell/$phase/3/$sequence"
            val fresh =
                PerfEchoRequest(
                    "run",
                    "cell",
                    reset,
                    phase,
                    3,
                    sequence,
                    correlation,
                    ticks.toString(),
                    "clock",
                    null,
                    null,
                    payload,
                )
            reused.updatePhase(phase, reset)
            reused.updateOperation(sequence.toLong(), ticks)
            assertArrayEquals(
                serializer.serialize(fresh).bytes(),
                serializer.serialize(reused).bytes(),
            )
        }
    }

    @Test
    fun localStreamsAdvanceOnlyAfterTheirOwnTerminal() = runBlocking {
        withTimeout(2000) {
            val entered = Array(2) { CompletableDeferred<Unit>() }
            val released = Array(2) { CompletableDeferred<Unit>() }
            val advanced = CompletableDeferred<Unit>()
            val calls = AtomicIntegerArray(2)
            val done = async {
                runTerminalStreams(2, { true }) { stream ->
                    if (calls.incrementAndGet(stream) == 1) {
                        entered[stream].complete(Unit)
                        released[stream].await()
                        true
                    } else {
                        advanced.complete(Unit)
                        false
                    }
                }
            }
            entered.forEach { it.await() }
            assertEquals(listOf(1, 1), List(2) { calls.get(it) })
            released[0].complete(Unit)
            advanced.await()
            assertEquals(listOf(2, 1), List(2) { calls.get(it) })
            released[1].complete(Unit)
            done.await()
        }
    }

    @Test
    fun streamTargetsAreAssignedForEachStreamAtSetup() {
        assertEquals(
            listOf("spot-a", "spot-b", "spot-a", "spot-b", "spot-a"),
            planStreamTargets(listOf("spot-a", "spot-b"), 5),
        )
    }
}
