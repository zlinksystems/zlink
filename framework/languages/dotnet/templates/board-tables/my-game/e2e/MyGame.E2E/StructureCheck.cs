using System.Text.Json.Nodes;
using MyGame.Shared;

namespace MyGame.E2E;

internal static class StructureCheck
{
    private static readonly (
        string From,
        string To,
        string Label,
        string? Semantic
    )[] RequiredEdges =
    [
        ("players", "session", "STREAM", null),
        ("session", "tableA", "relay", null),
        ("tableA", "location", "Location / lease", "location-authority"),
        ("tableA", "matchmaker", "match requests", null),
        ("matchmaker", "tableA", "room preparation", null),
        ("tableA", "api", "loadPlayer / commitRound", null),
        ("tableB", "api", "loadPlayer / commitRound", null),
        ("api", "redis", "Player records / round results", null),
    ];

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
        if (node is not JsonArray values || values.Count == 0)
            throw new InvalidDataException($"Missing or invalid {name} array.");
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
        Validate(root, document);
        Console.WriteLine("✓ structure agrees with configs and typed contracts");
    }

    private static void Validate(string root, JsonObject document)
    {
        Require(
            document["version"] is JsonValue version
                && version.TryGetValue<int>(out var number)
                && number == 1,
            "Unsupported structure version."
        );
        foreach (var field in new[] { "id", "name", "language" })
            Text(document, field);
        Require(
            Text(document, "language") == "dotnet",
            "Structure language differs from this server."
        );
        ValidateRun(document);
        var ids = new HashSet<string>(StringComparer.Ordinal);
        var prefix =
            Path.GetFullPath(root)
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            + Path.DirectorySeparatorChar;
        var pathComparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;
        foreach (var node in Array(document, "nodes"))
        {
            var id = Text(node, "id");
            Require(ids.Add(id), "Duplicate node ID.");
            var role = Text(node, "role");
            Text(node, "title");
            if (role == "external")
            {
                Require(
                    node!["config"] is null,
                    "External nodes must not have server configuration."
                );
                continue;
            }
            var relative = Text(node, "config");
            var config = Path.GetFullPath(Path.Combine(root, relative));
            Require(
                !Path.IsPathRooted(relative)
                    && !relative.Contains('\\')
                    && config.StartsWith(prefix, pathComparison)
                    && File.Exists(config),
                "Configuration is missing, not relative, or outside the project."
            );
            if (role is "location-store" or "player-db")
                continue;
            var loaded = NodeSettings.Load(new[] { "--config", config });
            Require(loaded.Id == id, "Configuration ID differs from structure ID.");
        }
        var channels = Array(document, "channels");
        var spotIds = new HashSet<string>(StringComparer.Ordinal);
        var logicalIds = new HashSet<string>(StringComparer.Ordinal);

        var spots = Array(document, "spots");
        var tableNodes = Array(document, "nodes")
            .Where(node => Text(node, "role") == "table")
            .Select(node => Text(node, "id"))
            .ToHashSet(StringComparer.Ordinal);
        var recordsOwners = new HashSet<string>(StringComparer.Ordinal);
        foreach (var channel in channels)
        {
            var owner = Text(channel, "owner");
            Require(
                ids.Contains(owner)
                    && Text(channel, "kind") == "client-server"
                    && Text(channel, "name") == PlayerRecords.Channel
                    && Text(channel, "role") == (owner == "api" ? "server" : "client")
                    && recordsOwners.Add(owner),
                "Invalid player records channel."
            );
        }
        Require(
            recordsOwners.SetEquals(tableNodes.Append("api")),
            "Missing player records channel role."
        );
        foreach (var spot in spots)
        {
            Require(spotIds.Add(Text(spot, "id")), "Duplicate Spot ID.");
            var owner = Text(spot, "owner");
            var kind = Text(spot, "kind");
            if (kind == "instance")
            {
                var id = Text(spot, "logicalId");
                var instanceType = Text(spot, "type");
                Require(
                    spot!["dynamic"] is null
                        && logicalIds.Add(id)
                        && (
                            (instanceType, id) switch
                            {
                                (MatchNames.PoolType, MatchNames.PoolKey) => owner == "matchmaker",
                                (MatchNames.RoomProvisionerType, MatchNames.RoomProvisionerKey) =>
                                    tableNodes.Contains(owner),
                                _ => false,
                            }
                        ),
                    "Invalid matchmaking Instance Spot."
                );
                continue;
            }
            Require(tableNodes.Contains(owner), "Spot owner must host the Table runtime.");
            if (kind == "entry")
            {
                Require(
                    spot!["type"] is null && spot["logicalId"] is null && spot["dynamic"] is null,
                    "Entry must not claim a stable type, logical ID or dynamic family."
                );
                continue;
            }
            var type = Text(spot, "type");
            Require(
                kind == "user" && type == GameNames.TableType,
                "Spot kind or type differs from server registration."
            );
            var dynamic = false;
            if (spot!["dynamic"] is JsonNode dynamicNode)
            {
                Require(
                    dynamicNode is JsonValue flag && flag.TryGetValue<bool>(out dynamic),
                    "Invalid dynamic flag."
                );
            }
            if (dynamic)
                Require(spot["logicalId"] is null, "Dynamic Spot family must omit logicalId.");
            else
                Require(logicalIds.Add(Text(spot, "logicalId")), "Duplicate logical Spot ID.");
        }
        Require(
            spots.Any(spot =>
                Text(spot, "kind") == "user"
                && Text(spot, "type") == GameNames.TableType
                && spot!["dynamic"]?.GetValue<bool>() == true
            ),
            "Missing dynamic Table family."
        );
        foreach (var tableNode in tableNodes)
            Require(
                spots.Count(spot =>
                    Text(spot, "kind") == "entry" && Text(spot, "owner") == tableNode
                ) == 1,
                $"play node (table) must declare exactly one application Entry Spot: {tableNode}."
            );
        Require(
            logicalIds.Contains(MatchNames.PoolKey)
                && logicalIds.Contains(MatchNames.RoomProvisionerKey),
            "Missing matchmaking Instance Spot."
        );
        var edges = Array(document, "edges");
        foreach (var required in RequiredEdges)
            Require(
                edges.Any(edge =>
                    Text(edge, "from") == required.From
                    && Text(edge, "to") == required.To
                    && Text(edge, "label") == required.Label
                    && edge?["semantic"]?.GetValue<string>() == required.Semantic
                ),
                $"Missing required edge: {required.From} -> {required.To} ({required.Label})."
            );
        foreach (var edge in edges)
        {
            Require(
                ids.Contains(Text(edge, "from")) && ids.Contains(Text(edge, "to")),
                "Unknown edge node."
            );
            Text(edge, "label");
            if (edge?["semantic"] is not null)
                Text(edge, "semantic");
        }
    }
}
