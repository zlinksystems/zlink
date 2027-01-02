using System.Text.Json.Nodes;
using MyGame.Shared;

namespace MyGame.E2E;

internal static class StructureCheck
{
    private static readonly string[] CommandShells = ["sh", "powershell"];

    private static void Require(bool condition, string message)
    {
        if (!condition)
            throw new InvalidDataException(message);
    }

    private static string Text(JsonNode? node, string name)
    {
        if (
            node?[name] is JsonValue value
            && value.TryGetValue<string>(out var text)
            && !string.IsNullOrWhiteSpace(text)
        )
            return text;
        throw new InvalidDataException($"Missing or invalid {name}.");
    }

    private static JsonObject Object(JsonNode? node, string name) =>
        node as JsonObject ?? throw new InvalidDataException($"Missing or invalid {name} object.");

    private static string[] Strings(JsonNode? node, string name)
    {
        var values = node as JsonArray ?? throw new InvalidDataException($"Missing {name} array.");
        Require(values.Count > 0, $"Empty {name} array.");
        var strings = new string[values.Count];
        for (var index = 0; index < values.Count; index++)
        {
            if (
                values[index] is not JsonValue value
                || !value.TryGetValue<string>(out var text)
                || string.IsNullOrWhiteSpace(text)
            )
                throw new InvalidDataException($"Missing or invalid {name} string.");
            strings[index] = text;
        }
        return strings;
    }

    private static void ValidateRun(JsonObject document)
    {
        var run = Object(document["run"], "run");
        var commands = Object(run["commands"], "run.commands");
        Require(
            commands.Count == CommandShells.Length && CommandShells.All(commands.ContainsKey),
            "run.commands must define sh and powershell."
        );
        foreach (var shell in CommandShells)
            _ = Strings(commands[shell], $"run.commands.{shell}");
        Require(
            Strings(run["scenarios"], "run.scenarios").SequenceEqual(Scenarios.All),
            "run.scenarios differs from the e2e scenario list."
        );
    }

    private static JsonArray Array(JsonObject document, string name)
    {
        var values =
            document[name] as JsonArray ?? throw new InvalidDataException($"Missing {name} array.");
        Require(values.All(value => value is JsonObject), $"Each {name} item must be an object.");
        return values;
    }

    public static void Run(string root, string? path)
    {
        var document =
            JsonNode.Parse(File.ReadAllText(path ?? Path.Combine(root, "zlink.structure.json")))
                as JsonObject
            ?? throw new InvalidDataException("Structure must be an object.");
        Validate(document);
        Console.WriteLine("✓ structure agrees with code layout and typed contracts");
    }

    private static void Validate(JsonObject document)
    {
        Require(document["version"]?.GetValue<int>() == 1, "Unsupported structure version.");
        Text(document, "id");
        Text(document, "name");
        Require(Text(document, "language") == "dotnet", "Language mismatch.");
        ValidateRun(document);
        var roles = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var node in Array(document, "nodes"))
        {
            var id = Text(node, "id");
            var role = Text(node, "role");
            Text(node, "title");
            Require(roles.TryAdd(id, role), $"Duplicate node {id}.");
        }
        Require(roles.Values.Contains("external"), "Missing external client node.");
        Require(roles.Values.Contains("single"), "Missing single server node.");
        Require(Array(document, "channels").Count == 0, "No channels are registered.");
        var spots = Array(document, "spots");
        var hasEntry = false;
        var hasRoom = false;
        var hasMatchmaking = false;
        foreach (var spot in spots)
        {
            var owner = Text(spot, "owner");
            Require(roles.ContainsKey(owner), "Unknown Spot owner.");
            var kind = Text(spot, "kind");
            if (kind == "entry")
            {
                hasEntry = true;
                continue;
            }
            var type = Text(spot, "type");
            Require(
                kind == "user" && (type == GameNames.RoomType || type == GameNames.MatchmakingType),
                "Spot kind or type differs from server registration."
            );
            if (type == GameNames.RoomType)
            {
                Require(spot!["dynamic"]?.GetValue<bool>() == true, "Room must be dynamic.");
                hasRoom = true;
            }
            if (type == GameNames.MatchmakingType)
            {
                Require(
                    Text(spot, "logicalId") == GameNames.MatchmakingId,
                    "Wrong matchmaking logicalId."
                );
                hasMatchmaking = true;
            }
        }
        Require(
            hasEntry && hasRoom && hasMatchmaking,
            "Missing required entry, room, or matchmaking spot."
        );
        foreach (var edge in Array(document, "edges"))
        {
            Require(
                roles.ContainsKey(Text(edge, "from")) && roles.ContainsKey(Text(edge, "to")),
                "Unknown edge node."
            );
            Text(edge, "label");
        }
    }
}
