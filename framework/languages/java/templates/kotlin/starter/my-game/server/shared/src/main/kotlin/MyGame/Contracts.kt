package MyGame

object Names {
    const val LANGUAGE = "kotlin"
    const val GAME_MESH = "game"
    const val PLAYERS_STREAM = "players"
    const val API_CHANNEL = "api"
    val SCENARIOS = Scenario.entries.map { it.id }
}

data class PingRequest(val message: String)

data class PingResponse(val message: String)

enum class Scenario(val id: String) {
    CONNECT("connect");

    companion object {
        fun parse(id: String) =
            entries.firstOrNull { it.id == id }
                ?: throw IllegalArgumentException("Unknown scenario: $id")
    }
}
