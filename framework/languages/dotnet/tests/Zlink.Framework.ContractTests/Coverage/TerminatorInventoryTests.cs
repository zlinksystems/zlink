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

        AssertSurface(
            dotnet,
            SectionNames(dotnet),
            [typeof(IZLinkFrameworkOptions).Assembly],
            type => type.IsInterface && Matches(type, CallTypeNamePrefix, CallTypeNameSuffix),
            EmptyTerminatorCallTypes,
            new Dictionary<string, string>()
        );
    }

    [Theory]
    [InlineData("httpClient")]
    [InlineData("streamConnector")]
    [InlineData("extensions")]
    public void Dotnet_package_call_types_and_terminators_match_manifest(string package)
    {
        using var manifest = ReadManifest(ContractSurfaceCoverage.FindRepositoryRoot());
        var inventory = manifest.RootElement.GetProperty("packages").GetProperty(package)
            .GetProperty("languages").GetProperty(".NET");
        var framework = manifest.RootElement.GetProperty("languages").GetProperty(".NET");
        Assembly[] assemblies;
        string[][] patterns;
        var exceptions = new Dictionary<string, string>(StringComparer.Ordinal);
        const string lifecycle =
            "Systems.Zlink.Stream.Connector.Contracts.Calls.IZlinkStreamLifecycleCall";
        switch (package)
        {
            case "httpClient":
                assemblies = [typeof(Zlink.HttpClient.ZLinkHttpRequestBuilder).Assembly];
                patterns = [["ZLinkHttp", "RequestBuilder"]];
                break;
            case "streamConnector":
                assemblies = [typeof(Systems.Zlink.Stream.Connector.Contracts.Calls.IZlinkStreamRequestCall).Assembly];
                patterns = [["IZlinkStream", "Call"], ["ZlinkStreamTyped", "Builder"]];
                exceptions.Add(lifecycle, "Async");
                break;
            default:
                assemblies =
                [
                    typeof(AspNetCore.ServiceCollectionExtensions).Assembly,
                    typeof(global::Zlink.Framework.Codecs.MessagePack.ZLinkMessagePackCodec).Assembly,
                    typeof(global::Zlink.Framework.Codecs.Protobuf.ZLinkProtobufCodec).Assembly,
                    typeof(global::Zlink.Framework.Locations.Etcd.ZLinkEtcdLocationOptions).Assembly,
                    typeof(global::Zlink.Framework.Locations.Postgresql.ZLinkPostgresqlLocationOptions).Assembly,
                    typeof(global::Zlink.Framework.Locations.Redis.ZLinkRedisLocationOptions).Assembly,
                ];
                patterns = [["IZLink", "Call"], ["ZLink", "RequestBuilder"]];
                break;
        }

        var filter = inventory.GetProperty("callTypeFilter");
        Assert.Equal(
            new[] { "assemblies", "namePatterns" },
            filter.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal)
        );
        Assert.Equal(
            assemblies.Select(assembly => assembly.GetName().Name),
            filter.GetProperty("assemblies").EnumerateArray().Select(value => value.GetString())
        );
        Assert.Equal(
            patterns.Select(pattern => string.Join(":", pattern)),
            filter.GetProperty("namePatterns").EnumerateArray()
                .Select(value => string.Join(":", value.EnumerateArray().Select(item => item.GetString())))
        );
        AssertSurface(
            inventory,
            SectionNames(framework),
            assemblies,
            type => patterns.Any(pattern => Matches(type, pattern[0], pattern[1])),
            exceptions.Keys.ToHashSet(StringComparer.Ordinal),
            exceptions,
            allowEmpty: package == "extensions",
            compareCallbacks: true
        );
    }

    private static HashSet<string> SectionNames(JsonElement language) =>
        ReadNames(language.GetProperty("terminators").EnumerateObject().Select(name => name.Value));

    private static bool Matches(Type type, string prefix, string suffix)
    {
        var name = type.Name.Split('`', 2)[0];
        return name.StartsWith(prefix, StringComparison.Ordinal)
            && name.EndsWith(suffix, StringComparison.Ordinal);
    }

    private static void AssertSurface(
        JsonElement inventory,
        HashSet<string> sectionNames,
        Assembly[] assemblies,
        Func<Type, bool> matches,
        HashSet<string> emptyTypes,
        Dictionary<string, string> otherTerminators,
        bool allowEmpty = false,
        bool compareCallbacks = false
    )
    {
        var expected = inventory.GetProperty("callTypes").EnumerateArray()
            .ToDictionary(row => row.GetProperty("type").GetString()!, StringComparer.Ordinal);
        Assert.Equal(
            emptyTypes.Order(StringComparer.Ordinal),
            expected.Where(row => row.Value.GetProperty("terminators").GetArrayLength() == 0)
                .Select(row => row.Key).Order(StringComparer.Ordinal)
        );

        var differences = new List<string>();
        var found = new HashSet<string>(StringComparer.Ordinal);
        var visited = new HashSet<Type>();
        var pending = new Queue<Type>(assemblies.SelectMany(assembly => assembly.GetExportedTypes()));
        while (pending.TryDequeue(out var type))
        {
            if (type.HasElementType)
                pending.Enqueue(type.GetElementType()!);
            foreach (var argument in type.GenericTypeArguments)
                pending.Enqueue(argument);
            if (type.IsConstructedGenericType)
                type = type.GetGenericTypeDefinition();
            if (!assemblies.Contains(type.Assembly) || type.IsGenericParameter || !visited.Add(type))
                continue;

            var name = type.FullName!;
            var methods = (type.IsInterface
                    ? ContractSurfaceCoverage.EnumerateInterfaceMethods(type)
                    : type.GetMethods(BindingFlags.Public | BindingFlags.Instance
                        | BindingFlags.Static | BindingFlags.FlattenHierarchy))
                .Where(method => method.IsPublic && method.DeclaringType != typeof(object))
                .ToArray();
            foreach (var method in methods)
                pending.Enqueue(method.ReturnType);
            if (!type.IsVisible || !matches(type))
            {
                foreach (var method in methods.Where(method => sectionNames.Contains(method.Name)))
                    differences.Add($"{name}.{method.Name}: §16 method is outside the call type filter.");
                continue;
            }

            found.Add(name);
            var actual = new HashSet<string>(StringComparer.Ordinal);
            var actualCallbacks = new HashSet<string>(StringComparer.Ordinal);
            foreach (var method in methods.Where(method => !method.IsSpecialName))
            {
                var terminator = sectionNames.Contains(method.Name);
                if (method.IsStatic || ReturnsCallBuilder(method, type))
                {
                    if (terminator)
                        differences.Add($"{name}.{method.Name}: §16 terminator is static or returns the call builder.");
                    continue;
                }
                if (compareCallbacks && terminator && method.GetParameters().Any(parameter =>
                        typeof(Delegate).IsAssignableFrom(parameter.ParameterType)))
                    actualCallbacks.Add(method.Name);
                else
                    actual.Add(method.Name);
            }
            if (!expected.TryGetValue(name, out var row))
            {
                differences.Add($"{name}: public call type is missing from {ManifestPath}. "
                    + $"Methods: {string.Join(", ", actual.Order(StringComparer.Ordinal))}.");
                continue;
            }

            var expectedMethods = ReadNames(row.GetProperty("terminators").EnumerateArray());
            foreach (var method in expectedMethods.Except(sectionNames))
                differences.Add($"{name}.{method}: manifest terminator name is absent from §16.");
            var otherMethods = OptionalNames(row, "otherMethods");
            var expectedException = otherTerminators.GetValueOrDefault(name);
            Assert.Equal(
                expectedException is null ? [] : new[] { expectedException },
                otherMethods.Intersect(sectionNames).Order(StringComparer.Ordinal)
            );
            if (expectedException is not null)
                Assert.DoesNotContain(expectedException, expectedMethods);
            expectedMethods.UnionWith(otherMethods);
            var expectedCallbacks = OptionalNames(row, "callbackTerminators");
            foreach (var method in expectedCallbacks.Except(sectionNames))
                differences.Add($"{name}.{method}: callback terminator name is absent from §16.");
            CompareMethods(name, expectedMethods, actual, "method", differences);
            CompareMethods(name, expectedCallbacks, actualCallbacks, "callback terminator", differences);
        }

        Assert.True(allowEmpty || found.Count > 0 || expected.Count > 0, "Public call inventory is empty.");
        foreach (var name in expected.Keys.Except(found))
            differences.Add($"{name}: call type is missing from the public assembly.");
        Assert.True(differences.Count == 0,
            string.Join(Environment.NewLine, differences.Distinct().Order(StringComparer.Ordinal)));
    }

    private static void CompareMethods(
        string type, HashSet<string> expected, HashSet<string> actual, string kind, List<string> differences
    )
    {
        foreach (var method in expected.Except(actual))
            differences.Add($"{type}.{method}: manifest {kind} is missing from the public call type.");
        foreach (var method in actual.Except(expected))
            differences.Add($"{type}.{method}: unexpected public call {kind} is absent from the manifest.");
    }

    private static HashSet<string> OptionalNames(JsonElement row, string property) =>
        row.TryGetProperty(property, out var names) ? ReadNames(names.EnumerateArray()) : [];

    private static JsonDocument ReadManifest(string root)
    {
        return JsonDocument.Parse(File.ReadAllText(Path.Combine(root, ManifestPath)));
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

    private static HashSet<string> ReadNames(IEnumerable<JsonElement> values)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var value in values)
        {
            var name = value.GetString();
            Assert.False(string.IsNullOrWhiteSpace(name), "Expected a nonempty method name.");
            Assert.True(names.Add(name!), $"Duplicate method name {name}.");
        }
        return names;
    }

    private static bool ReturnsCallBuilder(MethodInfo method, Type callType)
    {
        // Fluent options return the same call. On the open metadata interface, self is TSelf.
        var returned = method.ReturnType;
        if (returned.IsConstructedGenericType)
            returned = returned.GetGenericTypeDefinition();
        return returned == callType
            || returned == method.DeclaringType
            || (
                method.DeclaringType == typeof(IZLinkMetadataCall<>)
                && method.ReturnType.IsGenericParameter
            );
    }
}
