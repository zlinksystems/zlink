package MyGame.e2e;

import MyGame.*;

import com.fasterxml.jackson.databind.JsonNode;

import java.nio.file.*;
import java.util.*;

public final class Structure {
    private Structure() {}

    static void require(boolean value, String message) {
        if (!value) throw new IllegalStateException(message);
    }

    private static String text(JsonNode node, String key) {
        var value = node.get(key);
        require(
                value != null && value.isTextual() && !value.asText().isBlank(),
                "Missing string: " + key);
        return value.asText();
    }

    private static List<JsonNode> array(JsonNode node, String key) {
        var value = node.get(key);
        require(value != null && value.isArray(), "Missing array: " + key);
        var result = new ArrayList<JsonNode>();
        value.forEach(result::add);
        return result;
    }

    public static void check(Path root) throws Exception {
        var s = Json.MAPPER.readTree(root.resolve("zlink.structure.json").toFile());
        require(
                s.path("version").isIntegralNumber() && s.path("version").asInt() == 1,
                "Unsupported structure version");
        text(s, "id");
        text(s, "name");
        require(
                text(s, "language").equals(Names.LANGUAGE),
                "Structure language differs from server");
        var run = s.path("run");
        require(
                array(run, "scenarios").stream()
                        .map(JsonNode::asText)
                        .toList()
                        .equals(Names.SCENARIOS),
                "Scenario list differs from runner");
        var commands = run.path("commands");
        var shells = new HashSet<String>();
        commands.fieldNames().forEachRemaining(shells::add);
        require(shells.equals(Set.of("sh", "powershell")), "Invalid command shells");
        for (var shell : shells)
            require(
                    !array(commands, shell).isEmpty()
                            && array(commands, shell).stream()
                                    .allMatch(v -> v.isTextual() && !v.asText().isBlank()),
                    "Invalid commands");
        var ids = new HashSet<String>();
        for (var node : array(s, "nodes")) {
            var id = text(node, "id");
            require(ids.add(id), "Duplicate node ID: " + id);
            text(node, "role");
            text(node, "title");
        }
        require(ids.contains("server"), "A server node must be declared");
        require(array(s, "channels").isEmpty(), "No application channels are registered");
        var spotIds = new HashSet<String>();
        var spotTypes = new HashSet<String>();
        for (var spot : array(s, "spots")) {
            var id = text(spot, "id");
            require(spotIds.add(id), "Duplicate spot ID: " + id);
            var kind = text(spot, "kind");
            require(Set.of("entry", "user").contains(kind), "Invalid spot kind: " + kind);
            require(ids.contains(text(spot, "owner")), "Unknown spot owner");
            if (kind.equals("user")) spotTypes.add(text(spot, "type"));
        }
        require(
                spotTypes.equals(Set.of(Names.MATCHMAKING, Names.ROOM)),
                "Spot types differ from server");
        for (var edge : array(s, "edges")) {
            require(
                    ids.contains(text(edge, "from")) && ids.contains(text(edge, "to")),
                    "Unknown edge endpoint");
            text(edge, "label");
            if (edge.has("semantic")) text(edge, "semantic");
        }
        System.out.println("Structure: valid");
    }
}
