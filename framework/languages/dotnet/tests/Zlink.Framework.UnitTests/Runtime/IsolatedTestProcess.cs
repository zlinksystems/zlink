using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using Xunit.Abstractions;
using Xunit.Sdk;

namespace Zlink.Framework.UnitTests;

internal static class IsolatedTestProcess
{
    private const string EnvironmentVariable = "ZLINK_TEST_ISOLATED_PROCESS";
    private const string EntryPointFlag = "--isolated-test";

    // The child runs every case of a Theory method; the cases share the result of one child.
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
        var typeName =
            testClass.FullName
            ?? throw new InvalidOperationException($"Test type {testClass} has no FullName.");
        var testName = $"{typeName}.{methodName}";
        if (Environment.GetEnvironmentVariable(EnvironmentVariable) == testName)
            return false;

        await Children
            .GetOrAdd(
                (testName, processorCount),
                _ =>
                    new(() =>
                        RunChildAsync(
                            testClass.Assembly.Location,
                            typeName,
                            methodName,
                            processorCount
                        )
                    )
            )
            .Value;
        return true;
    }

    internal static int RunEntryPoint(string[] args)
    {
        if (args.Length != 3 || !string.Equals(args[0], EntryPointFlag, StringComparison.Ordinal))
            return 0;

        var typeName = args[1];
        var methodName = args[2];
        var assembly = typeof(IsolatedTestProcess).Assembly;
        return ExecuteTestMethod(assembly, typeName, methodName);
    }

    private static async Task RunChildAsync(
        string assemblyPath,
        string typeName,
        string methodName,
        int? processorCount
    )
    {
        // Execute the single xUnit method directly inside a fresh dotnet child process.
        // Avoids nested `dotnet vstest` -> `testhost` TCP protocol negotiation, which
        // intermittently times out after 90s before the test assembly is even loaded, and
        // avoids discovering all tests in the assembly for every isolated test.
        var testName = $"{typeName}.{methodName}";
        var start = new ProcessStartInfo(ResolveDotnetHostPath())
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add(assemblyPath);
        start.ArgumentList.Add(EntryPointFlag);
        start.ArgumentList.Add(typeName);
        start.ArgumentList.Add(methodName);
        start.Environment[EnvironmentVariable] = testName;
        if (processorCount is { } count)
            start.Environment["DOTNET_PROCESSOR_COUNT"] = count.ToString(
                CultureInfo.InvariantCulture
            );
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        Assert.True(process.ExitCode == 0, $"{await output}\n{await error}");
    }

    private static string ResolveDotnetHostPath()
    {
        var processPath = Environment.ProcessPath;
        if (!string.IsNullOrEmpty(processPath))
        {
            var fileName = Path.GetFileName(processPath);
            if (
                string.Equals(fileName, "dotnet", StringComparison.OrdinalIgnoreCase)
                || string.Equals(fileName, "dotnet.exe", StringComparison.OrdinalIgnoreCase)
            )
            {
                return processPath;
            }
        }

        return "dotnet";
    }

    internal static int ExecuteTestMethod(Assembly assembly, string typeName, string methodName)
    {
        var diagnosticSink = new NullSink();
        using var framework = new XunitTestFramework(diagnosticSink);
        using var discoverer = framework.GetDiscoverer(new ReflectionAssemblyInfo(assembly));
        using var discoverySink = new MethodDiscoverySink(methodName);
        var options = new DefaultFrameworkOptions();
        discoverer.Find(typeName, includeSourceInformation: false, discoverySink, options);
        discoverySink.Finished.Wait();

        if (discoverySink.TestCases.Count == 0)
        {
            Console.Error.WriteLine($"No xUnit test cases discovered for {typeName}.{methodName}.");
            return 1;
        }

        using var executor = framework.GetExecutor(assembly.GetName());
        using var executionSink = new MethodExecutionSink();
        executor.RunTests(discoverySink.TestCases, executionSink, options);
        executionSink.Finished.Wait();

        if (executionSink.Errors.Count > 0)
        {
            foreach (var error in executionSink.Errors)
                Console.Error.WriteLine(error);
            return 1;
        }

        if (executionSink.Total == 0)
        {
            Console.Error.WriteLine($"No xUnit test cases executed for {typeName}.{methodName}.");
            return 1;
        }

        return 0;
    }

    private sealed class NullSink : LongLivedMarshalByRefObject, IMessageSink
    {
        public bool OnMessage(IMessageSinkMessage message) => true;
    }

    private sealed class DefaultFrameworkOptions
        : LongLivedMarshalByRefObject,
            ITestFrameworkDiscoveryOptions,
            ITestFrameworkExecutionOptions
    {
        private readonly Dictionary<string, object?> _values = new(StringComparer.Ordinal);

        public TValue GetValue<TValue>(string name) =>
            _values.TryGetValue(name, out var value) && value is TValue typed ? typed : default!;

        public void SetValue<TValue>(string name, TValue value) => _values[name] = value;
    }

    private sealed class MethodDiscoverySink(string methodName)
        : LongLivedMarshalByRefObject,
            IMessageSink,
            IDisposable
    {
        private readonly object _gate = new();

        public List<ITestCase> TestCases { get; } = [];
        public ManualResetEventSlim Finished { get; } = new(false);

        public bool OnMessage(IMessageSinkMessage message)
        {
            if (
                message is ITestCaseDiscoveryMessage discovered
                && string.Equals(
                    discovered.TestCase.TestMethod.Method.Name,
                    methodName,
                    StringComparison.Ordinal
                )
            )
            {
                lock (_gate)
                    TestCases.Add(discovered.TestCase);
            }
            else if (message is IDiscoveryCompleteMessage)
            {
                Finished.Set();
            }

            return true;
        }

        public void Dispose() => Finished.Dispose();
    }

    private sealed class MethodExecutionSink
        : LongLivedMarshalByRefObject,
            IMessageSink,
            IDisposable
    {
        private readonly object _gate = new();

        public List<string> Errors { get; } = [];
        public int Total { get; private set; }
        public ManualResetEventSlim Finished { get; } = new(false);

        public bool OnMessage(IMessageSinkMessage message)
        {
            switch (message)
            {
                case ITestFailed failed:
                    RecordFailure(failed.Test.DisplayName, failed, failed.Output);
                    break;
                case IFailureInformation failure:
                    RecordFailure(message.GetType().Name, failure, output: null);
                    break;
                case ITestAssemblyFinished finished:
                    Total = finished.TestsRun;
                    Finished.Set();
                    break;
            }

            return true;
        }

        private void RecordFailure(string label, IFailureInformation failure, string? output)
        {
            var messages = ExceptionUtility.CombineMessages(failure);
            var stackTraces = ExceptionUtility.CombineStackTraces(failure);
            var text = string.IsNullOrWhiteSpace(output)
                ? $"{label}\n{messages}\n{stackTraces}"
                : $"{label}\n{messages}\n{stackTraces}\nOutput:\n{output}";
            lock (_gate)
                Errors.Add(text);
        }

        public void Dispose() => Finished.Dispose();
    }
}

internal static class IsolatedTestProcessProgram
{
    private static int Main(string[] args) => IsolatedTestProcess.RunEntryPoint(args);
}
