using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_perf_multi_runner_contract
{
    [Fact]
    public void build_dir_is_rejected_before_core_runtime_setup()
    {
        string runner = RunnerPath();
        string source = ReadSource(runner);
        const string error = "--build-dir is not supported by the .NET multi perf runner";

        int rejection = source.IndexOf(error, StringComparison.Ordinal);
        int coreSetup = source.IndexOf(
            "source \"${REPO_DIR}/bindings/tools/local_core_runtime.sh\"",
            StringComparison.Ordinal);
        Assert.True(rejection >= 0);
        Assert.True(coreSetup > rejection);
        Assert.Contains("--build-dir|--build-dir=*)", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("\nBUILD_DIR=", source, StringComparison.Ordinal);

        if (OperatingSystem.IsWindows())
            return;

        ProcessResult result = RunRunner(runner, "--build-dir", "alternate-build");
        Assert.Equal(1, result.ExitCode);
        Assert.Contains(error, result.StandardError, StringComparison.Ordinal);
        Assert.DoesNotContain("dotnet build", result.StandardOutput,
            StringComparison.Ordinal);
    }

    [Fact]
    public void reuse_skips_all_builds_and_validates_required_outputs()
    {
        string source = ReadSource(RunnerPath());
        string buildBody = FunctionBody(source, "ensure_build_output", "validate_reuse_outputs");
        string reuseBody = FunctionBody(source, "validate_reuse_outputs", "prepare_core_runtime");
        string streamBody = FunctionBody(source, "ensure_stream_client", "normalize_platform");

        Assert.True(buildBody.IndexOf("if [[ \"${REUSE_BUILD}\" -eq 1 ]]",
                StringComparison.Ordinal)
            < buildBody.IndexOf("dotnet build", StringComparison.Ordinal));
        Assert.Contains(".NET multi ${CONFIGURATION} perf output is missing",
            reuseBody, StringComparison.Ordinal);
        Assert.Contains("shared STREAM client is missing or not executable",
            reuseBody, StringComparison.Ordinal);
        Assert.True(streamBody.IndexOf("if [[ \"${REUSE_BUILD}\" -eq 1 ]]",
                StringComparison.Ordinal)
            < streamBody.IndexOf("cmake -S", StringComparison.Ordinal));

        int validation = source.IndexOf("validate_reuse_outputs\n",
            StringComparison.Ordinal);
        int resultDirectories = source.IndexOf("mkdir -p \"${RESULTS_ROOT}/multi/tmp\"",
            StringComparison.Ordinal);
        Assert.True(validation >= 0);
        Assert.True(resultDirectories > validation);

        if (OperatingSystem.IsWindows())
            return;

        ProcessResult result = RunRunner(
            RunnerPath(),
            new Dictionary<string, string?>
            {
                ["PERF_CONFIGURATION"] = "MissingRunnerContractOutput"
            },
            "--reuse-build", "--pattern", "DEALER_DEALER");
        Assert.Equal(1, result.ExitCode);
        Assert.Contains("--reuse-build requested but .NET multi " +
            "MissingRunnerContractOutput perf output is missing",
            result.StandardError, StringComparison.Ordinal);
        Assert.DoesNotContain("dotnet build", result.StandardOutput,
            StringComparison.Ordinal);
    }

    [Fact]
    public void clean_build_removes_only_fixed_perf_project_outputs()
    {
        string source = ReadSource(RunnerPath());
        string buildBody = FunctionBody(source, "ensure_build_output", "validate_reuse_outputs");

        Assert.Contains(
            "rm -rf \"${PROJECT_DIR}/bin\" \"${PROJECT_DIR}/obj\"",
            buildBody, StringComparison.Ordinal);
        Assert.DoesNotContain("rm -rf \"${DOTNET_DIR}", buildBody,
            StringComparison.Ordinal);
        Assert.True(buildBody.IndexOf("rm -rf", StringComparison.Ordinal)
            < buildBody.IndexOf("dotnet build", StringComparison.Ordinal));
    }

    [Fact]
    public void stream_non_tcp_cap_is_resolved_once_for_server_and_client()
    {
        string source = ReadSource(RunnerPath());
        string resolver = FunctionBody(source,
            "effective_clients_for_transport", "pattern_uses_control_pipe");
        int streamClientStart = source.IndexOf(
            "run_external_stream_client() {", StringComparison.Ordinal);
        int streamClientEnd = source.IndexOf(
            "\n}\n\nensure_build_output\n", streamClientStart,
            StringComparison.Ordinal);
        Assert.True(streamClientStart >= 0);
        Assert.True(streamClientEnd > streamClientStart);
        string streamClient = source[streamClientStart..streamClientEnd];

        Assert.Contains("${pattern}\" == \"STREAM", resolver,
            StringComparison.Ordinal);
        Assert.Contains("${transport}\" != \"tcp", resolver,
            StringComparison.Ordinal);
        Assert.Contains("${STREAM_NON_TCP_CLIENTS_MAX}", resolver,
            StringComparison.Ordinal);
        Assert.DoesNotContain("STREAM_NON_TCP_CLIENTS_MAX", streamClient,
            StringComparison.Ordinal);
        Assert.Contains("--ccu \"${stream_clients}\"", streamClient,
            StringComparison.Ordinal);
        Assert.Contains("PERF_MULTI_CLIENTS=${pattern_clients}", source,
            StringComparison.Ordinal);

        int resolution = source.LastIndexOf(
            "pattern_clients=\"$(effective_clients_for_transport",
            StringComparison.Ordinal);
        int serverStart = source.IndexOf(
            "run_multi_process \"server\"", resolution,
            StringComparison.Ordinal);
        Assert.True(resolution >= 0);
        Assert.True(serverStart > resolution,
            "the effective client count must be resolved before the server starts");

        string server = ReadSource(StreamServerSourcePath());
        Assert.Contains("int clientCount = ResolveMultiClients(options);",
            server, StringComparison.Ordinal);
        Assert.Contains("monitor, clientCount, readyTimeoutMs",
            server, StringComparison.Ordinal);
    }

    [Fact]
    public void multi_pattern_names_are_unprefixed_and_legacy_prefix_is_rejected()
    {
        string runner = RunnerPath();
        string source = ReadSource(runner);

        Assert.Contains("DEALER_DEALER,DEALER_ROUTER_SENDSEND", source,
            StringComparison.Ordinal);
        Assert.Contains("ROUTER_ROUTER_REQREP,PUBSUB,STREAM", source,
            StringComparison.Ordinal);
        Assert.DoesNotContain("items.append(f\"MULTI_", source,
            StringComparison.Ordinal);

        if (OperatingSystem.IsWindows())
            return;

        ProcessResult result = RunRunner(
            runner, "--pattern", "MULTI_ROUTER_ROUTER", "--duration", "2");
        Assert.Equal(1, result.ExitCode);
        Assert.Contains("unsupported multi pattern: MULTI_ROUTER_ROUTER",
            result.StandardError, StringComparison.Ordinal);
        Assert.DoesNotContain("dotnet build", result.StandardOutput,
            StringComparison.Ordinal);
    }

    [Fact]
    public void compatibility_runner_uses_explicit_suite_context()
    {
        string adapter = ReadSource(CompatibilityRunnerPath());
        string singleAdapter = ReadSource(SuiteCompatibilityRunnerPath(
            "single"));
        string multiAdapter = ReadSource(SuiteCompatibilityRunnerPath(
            "multi"));

        Assert.Contains("ap.add_argument(\"--suite\"", adapter,
            StringComparison.Ordinal);
        Assert.Contains("suite = args.suite", adapter,
            StringComparison.Ordinal);
        Assert.DoesNotContain("startswith(\"MULTI_\")", adapter,
            StringComparison.Ordinal);
        Assert.Contains("\"--suite\", \"single\"", singleAdapter,
            StringComparison.Ordinal);
        Assert.Contains("\"--suite\", \"multi\"", multiAdapter,
            StringComparison.Ordinal);
    }

    [Fact]
    public void reqrep_reply_only_ignores_disconnect_during_shutdown()
    {
        string source = ReadSource(ReqRepSourcePath());
        int replyStart = source.IndexOf(
            "private static bool ReplyReceived(Received received, RunnerControlState control)",
            StringComparison.Ordinal);
        Assert.True(replyStart >= 0);
        int replyEnd = source.IndexOf(
            "private static bool TryReceiveNoWait", replyStart,
            StringComparison.Ordinal);

        Assert.True(replyEnd > replyStart);
        string replyBody = source[replyStart..replyEnd];
        // Keep the same reply classification on first delivery and retry.
        Assert.Equal(2, Regex.Matches(source, @"\bReplyReceived\((?:received|reply), control\)").Count);
        Assert.DoesNotContain("CancellationToken", replyBody,
            StringComparison.Ordinal);
        Assert.DoesNotContain("IsCancellationRequested", replyBody,
            StringComparison.Ordinal);
        Assert.Matches(@"received\.Reply\(\)[\s\S]*?reply\.Submit\(\);\s*return true;",
            replyBody);
        Assert.Matches(
            @"catch \(ZlinkSubmitException ex\) when \(ex\.Result == ZlinkSubmitException\.ErrorCode\.Backpressured\s*"
            + @"&& IsWouldBlock\(ex\.NativeErrno\)\)\s*\{\s*return false;\s*\}",
            replyBody);
        Assert.Matches(
            @"catch \(ZlinkSubmitException ex\) when \(control\.StopRequested\s*"
            + @"&& ex\.Result == ZlinkSubmitException\.ErrorCode\.NotConnected\)\s*\{\s*return true;\s*\}",
            replyBody);
        // Any other exception must escape, including NotConnected during active work.
        Assert.Equal(2, Regex.Matches(replyBody, @"\bcatch\b").Count);
    }

    /// <summary>
    /// Reads a repository file for content assertions with line breaks normalised to
    /// <c>\n</c>, because these assertions compare content, not the checkout's line endings
    /// (#578). The runner, adapter and source needles below write their line breaks as
    /// <c>\n</c>; a CRLF checkout must not change the verdict.
    /// </summary>
    private static string ReadSource(string path) =>
        File.ReadAllText(path).Replace("\r\n", "\n", StringComparison.Ordinal);

    [Fact]
    public void content_assertions_ignore_the_checkout_line_endings()
    {
        const string needle = "\n}\n\nensure_build_output\n";
        string lfText = ReadSource(RunnerPath());
        Assert.Contains(needle, lfText, StringComparison.Ordinal);

        DirectoryInfo tempRoot = Directory.CreateTempSubdirectory("zlink-perf-runner-eol-");
        try
        {
            string lfCopy = Path.Combine(tempRoot.FullName, "lf.sh");
            string crlfCopy = Path.Combine(tempRoot.FullName, "crlf.sh");
            File.WriteAllText(lfCopy, lfText);
            File.WriteAllText(crlfCopy, lfText.Replace("\n", "\r\n", StringComparison.Ordinal));

            Assert.Contains(needle, ReadSource(lfCopy), StringComparison.Ordinal);
            Assert.Contains(needle, ReadSource(crlfCopy), StringComparison.Ordinal);
            // Negative control: read unnormalised, the CRLF copy misses the needle. If this
            // ever passes, ReadSource() is no longer load-bearing.
            Assert.DoesNotContain(needle, File.ReadAllText(crlfCopy), StringComparison.Ordinal);
            Assert.Contains(needle, File.ReadAllText(lfCopy), StringComparison.Ordinal);
        }
        finally
        {
            tempRoot.Delete(recursive: true);
        }
    }

    private static string FunctionBody(string source, string name, string nextName)
    {
        int start = source.IndexOf($"{name}() {{", StringComparison.Ordinal);
        int end = source.IndexOf($"{nextName}() {{", start, StringComparison.Ordinal);
        Assert.True(start >= 0, $"function not found: {name}");
        Assert.True(end > start, $"function boundary not found: {nextName}");
        return source[start..end];
    }

    private static ProcessResult RunRunner(string runner, params string[] arguments) =>
        RunRunner(runner, null, arguments);

    private static ProcessResult RunRunner(
        string runner,
        IReadOnlyDictionary<string, string?>? environment,
        params string[] arguments)
    {
        var start = new ProcessStartInfo("/bin/bash")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        };
        start.ArgumentList.Add(runner);
        foreach (string argument in arguments)
            start.ArgumentList.Add(argument);
        if (environment != null)
        {
            foreach ((string key, string? value) in environment)
                start.Environment[key] = value;
        }

        using Process process = Process.Start(start)
            ?? throw new InvalidOperationException("failed to start .NET perf runner");
        string stdout = process.StandardOutput.ReadToEnd();
        string stderr = process.StandardError.ReadToEnd();
        Assert.True(process.WaitForExit(10_000), "perf runner validation timed out");
        return new ProcessResult(process.ExitCode, stdout, stderr);
    }

    private static string RunnerPath([CallerFilePath] string file = "") =>
        Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!, "..", "..", "perf", "multi",
            "run_benchmarks.sh"));

    private static string ReqRepSourcePath(
        [CallerFilePath] string file = "") =>
        Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!, "..", "..", "perf", "multi",
            "Zlink.BindingBench.Multi", "src", "PerfMultiSocketReqRep.cs"));

    private static string CompatibilityRunnerPath(
        [CallerFilePath] string file = "") =>
        Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!, "..", "..", "perf",
            "run_comparison.py"));

    private static string SuiteCompatibilityRunnerPath(
        string suite,
        [CallerFilePath] string file = "") =>
        Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!, "..", "..", "perf", suite,
            "run_comparison.py"));

    private static string StreamServerSourcePath(
        [CallerFilePath] string file = "") =>
        Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(file)!, "..", "..", "perf", "multi",
            "Zlink.BindingBench.Multi", "src", "PerfMultiStreamServer.cs"));

    private sealed record ProcessResult(
        int ExitCode,
        string StandardOutput,
        string StandardError);
}
