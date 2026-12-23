using System.Collections.Concurrent;
using System.Diagnostics;

namespace Zlink.Framework.UnitTests;

internal static class IsolatedTestProcess
{
    private const string EnvironmentVariable = "ZLINK_TEST_ISOLATED_PROCESS";

    // The filter selects a method, so one child already runs every case of a
    // Theory; the cases share that child's result.
    private static readonly ConcurrentDictionary<
        (string TestName, int? ProcessorCount),
        Lazy<Task>
    > Children = new();

    internal static async Task<bool> RunIsolatedAsync(
        Type testClass,
        string methodName,
        int? processorCount = null
    )
    {
        var testName = $"{testClass.FullName}.{methodName}";
        if (Environment.GetEnvironmentVariable(EnvironmentVariable) == testName)
            return false;

        await Children
            .GetOrAdd(
                (testName, processorCount),
                _ => new(() => RunChildAsync(testClass.Assembly.Location, testName, processorCount))
            )
            .Value;
        return true;
    }

    private static async Task RunChildAsync(
        string assemblyPath,
        string testName,
        int? processorCount
    )
    {
        // The injected poller must own a fresh process pool. Other tests
        // may still retain sources in the current process generation.
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add("vstest");
        start.ArgumentList.Add(assemblyPath);
        start.ArgumentList.Add($"--TestCaseFilter:FullyQualifiedName={testName}");
        start.ArgumentList.Add("--");
        start.ArgumentList.Add("RunConfiguration.TreatNoTestsAsError=true");
        start.Environment[EnvironmentVariable] = testName;
        if (processorCount is { } count)
            start.Environment["DOTNET_PROCESSOR_COUNT"] = count.ToString(
                System.Globalization.CultureInfo.InvariantCulture
            );
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        Assert.True(process.ExitCode == 0, $"{await output}\n{await error}");
    }
}
