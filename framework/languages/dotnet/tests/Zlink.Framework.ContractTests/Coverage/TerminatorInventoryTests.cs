using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Zlink.Framework.ContractTests.Coverage;

public sealed class TerminatorInventoryTests
{
    private const string ManifestPath = "framework/doc/contract-inventory/terminators.json";
    private const string SpecPath =
        "framework/doc/framework/common/spec/server/01-execution/01-submit-and-completion.ko.md";
    private const string CallTypeNamePrefix = "IZLink";
    private const string CallTypeNameSuffix = "Call";

    private static readonly HashSet<string> EmptyTerminatorCallTypes =
    [
        // Defer-only actor lifecycle calls.
        "Zlink.Framework.Contracts.Actors.IZLinkActorDeferredJoinCall",
        "Zlink.Framework.Contracts.Actors.IZLinkActorJoinEntrySpotCall",
        "Zlink.Framework.Contracts.Actors.IZLinkActorJoinSpotCall",
        // Shared fluent metadata base; concrete calls provide the terminators.
        "Zlink.Framework.Contracts.Channels.IZLinkMetadataCall`1",
        // Defer-only relocation readiness call.
        "Zlink.Framework.Contracts.Spots.IZLinkSpotRelocationReadyCall",
    ];

    [Fact]
    public void Manifest_terminator_names_match_section_16()
    {
        var root = ContractSurfaceCoverage.FindRepositoryRoot();
        using var manifest = ReadManifest(root);
        var languages = manifest.RootElement.GetProperty("languages");
        var section = File.ReadLines(Path.Combine(root, SpecPath))
            .SkipWhile(line => !line.StartsWith("## 16. ", StringComparison.Ordinal))
            .Skip(1)
            .TakeWhile(line => !line.StartsWith("## ", StringComparison.Ordinal));
        var table = section
            .SkipWhile(line => !line.StartsWith("| 언어 |", StringComparison.Ordinal))
            .TakeWhile(line => line.StartsWith('|'))
            .Select(line => line.Split('|', StringSplitOptions.TrimEntries)[1..^1])
            .ToArray();

        Assert.True(table.Length > 2, $"The §16 language table is missing from {SpecPath}.");
        Assert.Equal(
            new[]
            {
                "언어",
                "일반 비동기 완료",
                "동기 blocking",
                "Spot turn 반납",
                "언어별 interface owner",
            },
            table[0]
        );
        var rows = table.Skip(2).ToDictionary(row => row[0], StringComparer.Ordinal);
        Assert.Equal(
            rows.Keys.Order(StringComparer.Ordinal),
            languages
                .EnumerateObject()
                .Select(language => language.Name)
                .Order(StringComparer.Ordinal)
        );

        string[] kinds = ["async", "blocking", "yield"];
        foreach (var (language, row) in rows)
        {
            Assert.True(row.Length == table[0].Length, $"Invalid §16 row for {language}.");
            var names = languages.GetProperty(language).GetProperty("terminators");
            Assert.Equal(
                kinds.Order(StringComparer.Ordinal),
                names.EnumerateObject().Select(name => name.Name).Order(StringComparer.Ordinal)
            );

            for (var index = 0; index < kinds.Length; index++)
            {
                var kind = kinds[index];
                var cell = row[index + 1];
                var specName = ReadSpecName(language, kind, cell);
                var manifestName = names.GetProperty(kind).GetString();
                Assert.True(
                    specName == manifestName,
                    $"§16 {language} {kind}: spec has {DescribeName(specName)}, "
                        + $"manifest has {DescribeName(manifestName)}."
                );
            }
        }
    }

    [Fact]
    public void Dotnet_public_call_types_and_terminators_match_manifest()
    {
        using var manifest = ReadManifest(ContractSurfaceCoverage.FindRepositoryRoot());
        var dotnet = manifest.RootElement.GetProperty("languages").GetProperty(".NET");
        var filter = dotnet.GetProperty("callTypeFilter");
        var prefix = filter.GetProperty("namePrefix").GetString();
        var suffix = filter.GetProperty("nameSuffix").GetString();
        Assert.Equal(CallTypeNamePrefix, prefix);
        Assert.Equal(CallTypeNameSuffix, suffix);

        var assembly = typeof(IZLinkFrameworkOptions).Assembly;
        var actual = assembly
            .GetExportedTypes()
            .Where(type =>
            {
                var name = type.Name.Split('`', 2)[0];
                return type.IsInterface
                    && name.StartsWith(CallTypeNamePrefix, StringComparison.Ordinal)
                    && name.EndsWith(CallTypeNameSuffix, StringComparison.Ordinal);
            })
            .ToDictionary(type => type.FullName!, StringComparer.Ordinal);
        var expected = dotnet
            .GetProperty("callTypes")
            .EnumerateArray()
            .ToDictionary(row => row.GetProperty("type").GetString()!, StringComparer.Ordinal);
        var emptyTerminatorTypes = expected
            .Where(row => ReadNames(row.Value.GetProperty("terminators")).Count == 0)
            .Select(row => row.Key)
            .ToHashSet(StringComparer.Ordinal);
        Assert.True(
            EmptyTerminatorCallTypes.SetEquals(emptyTerminatorTypes),
            "The .NET call types with no terminators must match the test-owned allowlist. "
                + $"Unexpected: {string.Join(", ", emptyTerminatorTypes.Except(EmptyTerminatorCallTypes))}. "
                + $"Missing: {string.Join(", ", EmptyTerminatorCallTypes.Except(emptyTerminatorTypes))}."
        );
        var sectionNames = dotnet
            .GetProperty("terminators")
            .EnumerateObject()
            .Select(name => name.Value.GetString())
            .ToHashSet(StringComparer.Ordinal);

        Assert.True(
            actual.Count > 0 || expected.Count > 0,
            "The .NET public call inventory is empty."
        );
        var differences = new List<string>();
        foreach (var name in actual.Keys.Union(expected.Keys).Order(StringComparer.Ordinal))
        {
            if (!actual.TryGetValue(name, out var type))
            {
                differences.Add($"{name}: call type is missing from the public assembly.");
                continue;
            }

            var actualNames = new HashSet<string>(StringComparer.Ordinal);
            var methods = ContractSurfaceCoverage
                .EnumerateInterfaceMethods(type)
                .Where(method => method.IsPublic && !method.IsStatic && !method.IsSpecialName);
            foreach (var method in methods)
            {
                if (!ReturnsCallBuilder(method, type))
                    actualNames.Add(method.Name);
                else if (sectionNames.Contains(method.Name))
                    differences.Add(
                        $"{name}.{method.Name}: §16 terminator returns a call builder."
                    );
            }
            if (!expected.TryGetValue(name, out var row))
            {
                differences.Add(
                    $"{name}: public call type is missing from {ManifestPath}. "
                        + $"Methods: {string.Join(", ", actualNames.Order(StringComparer.Ordinal))}."
                );
                continue;
            }

            var expectedNames = ReadNames(row.GetProperty("terminators"));
            foreach (var terminator in expectedNames.Except(sectionNames, StringComparer.Ordinal))
                differences.Add(
                    $"{name}.{terminator}: manifest terminator name is absent from §16."
                );

            if (row.TryGetProperty("otherMethods", out var otherMethods))
            {
                foreach (var method in ReadNames(otherMethods))
                {
                    if (sectionNames.Contains(method))
                        differences.Add(
                            $"{name}.{method}: §16 terminator is listed as another method."
                        );
                    expectedNames.Add(method);
                }
            }

            foreach (var method in expectedNames.Except(actualNames).Order(StringComparer.Ordinal))
                differences.Add(
                    $"{name}.{method}: manifest method is missing from the public call type."
                );
            foreach (var method in actualNames.Except(expectedNames).Order(StringComparer.Ordinal))
                differences.Add(
                    $"{name}.{method}: unexpected public call method is absent from the manifest."
                );
        }

        Assert.True(differences.Count == 0, string.Join(Environment.NewLine, differences));
    }

    private static JsonDocument ReadManifest(string root)
    {
        var manifestPath = Environment.GetEnvironmentVariable("ZLINK_TERMINATOR_MANIFEST_PATH");
        return JsonDocument.Parse(
            File.ReadAllText(
                string.IsNullOrEmpty(manifestPath) ? Path.Combine(root, ManifestPath) : manifestPath
            )
        );
    }

    private static string? ReadSpecName(string language, string kind, string cell)
    {
        if (language == "Node.js" && kind == "blocking" && cell == "**제공하지 않는다(§4.1)**")
            return null;

        var matches = Regex.Matches(cell, @"`([A-Za-z_][A-Za-z0-9_]*)\([^`]*\)`");
        Assert.True(matches.Count == 1, $"Invalid §16 {language} {kind} cell: {cell}");
        return matches[0].Groups[1].Value;
    }

    private static string DescribeName(string? name) =>
        name is null ? "no terminator" : $"'{name}'";

    private static HashSet<string> ReadNames(JsonElement names)
    {
        return names
            .EnumerateArray()
            .Select(name => name.GetString()!)
            .ToHashSet(StringComparer.Ordinal);
    }

    private static bool ReturnsCallBuilder(MethodInfo method, Type callType)
    {
        // Fluent options return the same call. On the open metadata interface, self is TSelf.
        return method.ReturnType == callType
            || method.ReturnType == method.DeclaringType
            || (
                method.DeclaringType == typeof(IZLinkMetadataCall<>)
                && method.ReturnType.IsGenericParameter
            );
    }
}
