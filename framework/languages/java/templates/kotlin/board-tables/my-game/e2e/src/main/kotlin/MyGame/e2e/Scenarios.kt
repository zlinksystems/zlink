package MyGame.e2e

import MyGame.*
import java.util.UUID

private fun assertChips(view: TableView) =
    check(view.seats.sumOf { it.chips } + view.pot == Rules.INITIAL_CHIPS * 2)

private fun same(before: TableView, after: TableView) {
    check(after.copy(nodeId = before.nodeId) == before) { "State changed: $before -> $after" }
}

internal fun result(result: HandResult, cards: List<List<Int>>, bets: List<Long>) {
    check(result.hands.map { it.cards } == cards)
    val scores = cards.map { it.sumOf { card -> card % Rules.RANKS + Rules.MIN_RANK } }
    val winners = scores.indices.filter { scores[it] == scores.max() }
    check(result.winners == winners && result.pot == bets.sum())
    val expected =
        bets.indices.map {
            Rules.INITIAL_CHIPS - bets[it] +
                if (it in winners)
                    bets.sum() / winners.size +
                        if (it == winners.first()) bets.sum() % winners.size else 0
                else 0
        }
    check(result.seats.map { it.chips } == expected)
    check(result.seats.all { it.cardCount == 0 })
    check(result.seats.sumOf { it.chips } == Rules.INITIAL_CHIPS * 2)
}

private suspend fun view(client: Client): TableView {
    client.clear()
    client.send(TableViewRequest())
    return client.next<TableView>()
}

suspend fun scenario(
    id: String,
    endpoint: String,
    nodes: Nodes? = null,
    expectedNode: String? = null,
) {
    if (id == "match" || id == "match-cancel") {
        matchScenario(endpoint, cancelFirst = id == "match-cancel")
        return
    }
    val suffix = UUID.randomUUID().toString()
    val tableId = "table-$suffix"
    var p1 = Client(endpoint, "p1-$suffix", tableId)
    var p2 = Client(endpoint, "p2-$suffix", tableId)
    var primaryFailure: Exception? = null
    try {
        val first = p1.connect()
        val second = p2.connect()
        if (expectedNode != null)
            check(first.nodeId == expectedNode && second.nodeId == expectedNode) {
                "Replacement node did not host new work"
            }
        check(first.yourSeat == 0 && first.seats.single().chips == Rules.INITIAL_CHIPS)
        check(
            second.yourSeat == 1 &&
                second.seats.map { it.chips } == listOf(Rules.INITIAL_CHIPS, Rules.INITIAL_CHIPS)
        )
        val session1 = p1.sessionInfo()
        val session2 = p2.sessionInfo()
        p2.clear()
        p2.send(HandResult(0L, 0L, emptyList(), emptyList(), emptyList()))
        val packetRejection = p2.next<ActionRejected>()
        check(
            packetRejection.reason == Rules.PACKET_NOT_ALLOWED && packetRejection.retryAfterMs == 0
        )
        same(second, view(p2))
        check(p2.next<HandDealt>().cards.isEmpty())
        p1.clear()
        p2.clear()
        p1.send(StartHandRequest())
        val cards1 = p1.next<HandDealt>()
        val cards2 = p2.next<HandDealt>()
        check(cards1.cards.size == Rules.CARDS && cards2.cards.size == Rules.CARDS)
        check((cards1.cards + cards2.cards).toSet().size == Rules.CARDS * 2)
        val start1 = p1.next<TableView> { it.inHand && it.turnSeat == 0 }
        p2.next<TableView> { it.inHand && it.turnSeat == 0 }
        if (id == "table") {
            val beforeOutOfTurn = view(p2)
            p2.send(BetRequest(cards2.handNumber, 50L))
            val outOfTurn = p2.next<ActionRejected>()
            check(outOfTurn.reason == Rules.NOT_YOUR_TURN && outOfTurn.retryAfterMs == 0)
            same(beforeOutOfTurn, view(p2))

            val beforeLimit = view(p1)
            p1.send(BetRequest(cards1.handNumber, Rules.MAX_CONTRACT_INTEGER + 1L))
            val overLimit = p1.next<ActionRejected>()
            check(overLimit.reason == Rules.INTEGER_OUT_OF_RANGE && overLimit.retryAfterMs == 0)
            same(beforeLimit, view(p1))

            val beforeAmount = view(p1)
            p1.send(BetRequest(cards1.handNumber, Rules.INITIAL_CHIPS + 1L))
            val invalidAmount = p1.next<ActionRejected>()
            check(invalidAmount.reason == Rules.INVALID_AMOUNT && invalidAmount.retryAfterMs == 0)
            same(beforeAmount, view(p1))
        }
        val bet1 = if (id == "table") 100L else 10L
        p1.send(BetRequest(cards1.handNumber, bet1))
        val before1 = p1.next<TableView> { it.turnSeat == 1 && it.pot == bet1 }
        val before2 = p2.next<TableView> { it.turnSeat == 1 && it.pot == bet1 }
        assertChips(before1)
        when (id) {
            "reconnect" -> {
                p2.close()
                p2 = Client(endpoint, p2.playerId, tableId)
                val rejoined = p2.connect(reconnect = true)
                val rejoinedSession = p2.sessionInfo()
                check(rejoinedSession.sessionId != session2.sessionId)
                check(rejoinedSession.actorId == session2.actorId)
                check(rejoinedSession.objectGeneration == session2.objectGeneration)
                same(before2, rejoined)
                check(p2.next<HandDealt>() == cards2)
                check(p1.sessionInfo() == session1 && p1.disconnects == 0 && p2.disconnects == 0)
            }
            "update" -> {
                requireNotNull(nodes).drain(before1.nodeId)
                val after1 = view(p1)
                val after2 = view(p2)
                check(after1.nodeId != before1.nodeId && after2.nodeId == after1.nodeId)
                same(before1, after1)
                same(before2, after2)
                check(p1.next<HandDealt>() == cards1 && p2.next<HandDealt>() == cards2)
                check(p1.sessionInfo() == session1 && p2.sessionInfo() == session2)
                check(p1.disconnects == 0 && p2.disconnects == 0)
            }
        }
        // Only HandDealt may carry private cards before settlement; its recipient owns them.
        listOf(p1 to cards1, p2 to cards2).forEach { (player, dealt) ->
            synchronized(player.history) {
                player.history.forEach { message ->
                    when (message) {
                        is HandDealt -> if (message.cards.isNotEmpty()) check(message == dealt)
                        is TableView -> check(message.seats.all { it.cardCount in 0..Rules.CARDS })
                        is ActionRejected -> Unit
                        else -> error("Unexpected pre-settlement message: $message")
                    }
                }
            }
        }
        val bet2 = 50L
        p2.send(BetRequest(cards2.handNumber, bet2))
        val result1 = p1.next<HandResult>()
        val result2 = p2.next<HandResult>()
        check(result1 == result2)
        result(result1, listOf(cards1.cards, cards2.cards), listOf(bet1, bet2))
        check(result1.handNumber == start1.handNumber)
        listOf(p1, p2).forEach { client ->
            val settled = view(client)
            val emptyHand = client.next<HandDealt>()
            check(
                !settled.inHand &&
                    settled.handNumber == result1.handNumber &&
                    settled.turnSeat == Rules.NO_SEAT &&
                    settled.pot == 0L &&
                    settled.seats == result1.seats &&
                    emptyHand.cards.isEmpty()
            )
        }
        if (id == "persist") {
            val balances = result1.seats.associate { it.playerId to it.chips }
            check(balances.getValue(p1.playerId) != Rules.INITIAL_CHIPS)
            p1.close()
            requireNotNull(nodes).replace(before1.nodeId)

            p1 = Client(endpoint, p1.playerId, "$tableId-reloaded")
            val record = p1.connect()
            val fresh = p1.sessionInfo()
            check(fresh.actorId == session1.actorId)
            check(fresh.objectGeneration > session1.objectGeneration) {
                "Persistence must be tested with a newly created Actor"
            }
            check(record.seats.single().chips == balances.getValue(p1.playerId)) {
                "Fresh Actor did not load its settled balance"
            }

            nodes.stop(record.nodeId)
            p1.clear()
            p1.send(TableViewRequest())
            check(p1.next<ActionRejected>() == ActionRejected(Rules.ACTOR_UNAVAILABLE, 0)) {
                "A relay to the stopped Table owner must return ActionRejected"
            }
            check(p1.sessionInfo() == fresh && p1.disconnects == 0) {
                "Relay failure closed or rebound the Session"
            }
        }
        if (id == "update") {
            requireNotNull(nodes).replace(before1.nodeId)
            scenario("table", endpoint, expectedNode = before1.nodeId)
        }
    } catch (failure: Exception) {
        primaryFailure = failure
        throw failure
    } finally {
        var cleanupFailure: Exception? = null
        for (player in listOf(p2, p1)) {
            try {
                player.close()
            } catch (failure: Exception) {
                if (cleanupFailure == null) cleanupFailure = failure
                else cleanupFailure.addSuppressed(failure)
            }
        }
        if (cleanupFailure != null) {
            if (primaryFailure != null) primaryFailure.addSuppressed(cleanupFailure)
            else throw cleanupFailure
        }
    }
}
