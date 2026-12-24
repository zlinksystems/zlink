using System.Reflection;

namespace App.Shared;

public sealed record Ask(int Id, string Text);
public sealed record Answer(int Id, string Text);
public sealed record Note(int Id, string Text);
public sealed record NotesQuery(string Run);
public sealed record NotesReport(int Count, string Joined);

public static class Versions
{
    // Prints the versions of the assemblies this process really loaded and
    // compares them with the expected ones.
    public static bool Check(string who)
    {
        var loaded = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => (a.GetName().Name ?? "").Contains("Zlink", StringComparison.OrdinalIgnoreCase))
            .ToDictionary(
                a => a.GetName().Name!,
                a => (a.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "?").Split('+')[0]);
        foreach (var (name, version) in loaded.OrderBy(x => x.Key))
            Console.WriteLine($"{who} loaded {name} {version}");
        var core = global::Systems.Zlink.Zlink.Version();
        var native = $"{core.Major}.{core.Minor}.{core.Patch}";
        Console.WriteLine($"{who} native core {native}, runtime {Environment.Version}, {System.Runtime.InteropServices.RuntimeInformation.RuntimeIdentifier}");
        var fv = Environment.GetEnvironmentVariable("FV");
        var bv = Environment.GetEnvironmentVariable("BV");
        var ok = loaded.GetValueOrDefault("Zlink.Framework") == fv
            && loaded.GetValueOrDefault("Zlink.Framework.AspNetCore") == fv
            && loaded.GetValueOrDefault("Systems.Zlink") == bv
            && native == bv;
        Console.WriteLine($"{who} versions {(ok ? "OK" : "WRONG")}");
        return ok;
    }
}
