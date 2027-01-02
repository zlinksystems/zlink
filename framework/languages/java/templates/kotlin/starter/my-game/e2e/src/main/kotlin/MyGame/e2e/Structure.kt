package MyGame.e2e

import MyGame.*
import com.fasterxml.jackson.databind.JsonNode
import java.nio.file.Path

private fun text(node: JsonNode, key: String): String {
    val value = node.get(key)
    check(value != null && value.isTextual && value.asText().isNotBlank()) {
        "Missing string: $key"
    }
    return value.asText()
}

private fun array(node: JsonNode, key: String): List<JsonNode> {
    val value = node.get(key)
    check(value != null && value.isArray) { "Missing array: $key" }
    return value.toList()
}

fun checkStructure(root: Path) {
    val s = Json.mapper.readTree(root.resolve("zlink.structure.json").toFile())
    check(s.path("version").isIntegralNumber && s.path("version").asInt() == 1) {
        "Unsupported structure version"
    }
    text(s, "id")
    text(s, "name")
    check(text(s, "language") == Names.LANGUAGE) { "Structure language differs from server" }
    val run = s.path("run")
    check(array(run, "scenarios").map { it.asText() } == Names.SCENARIOS) {
        "Scenario list differs from runner"
    }
    val commands = run.path("commands")
    val shells = commands.fieldNames().asSequence().toSet()
    check(shells == setOf("sh", "powershell")) { "Invalid command shells" }
    for (shell in shells) {
        val list = array(commands, shell)
        check(list.isNotEmpty() && list.all { it.isTextual && it.asText().isNotBlank() }) {
            "Invalid commands"
        }
    }
    val ids = linkedSetOf<String>()
    for (node in array(s, "nodes")) {
        val id = text(node, "id")
        check(ids.add(id)) { "Duplicate node ID: $id" }
        text(node, "role")
        text(node, "title")
    }
    check("server" in ids) { "A server node must be declared" }
    check(array(s, "channels").isEmpty()) { "No application channels are registered" }
    check(array(s, "spots").isEmpty()) { "No application Spots are registered" }
    for (edge in array(s, "edges")) {
        check(text(edge, "from") in ids && text(edge, "to") in ids) { "Unknown edge endpoint" }
        text(edge, "label")
        if (edge.has("semantic")) text(edge, "semantic")
    }
    println("Structure: valid")
}
