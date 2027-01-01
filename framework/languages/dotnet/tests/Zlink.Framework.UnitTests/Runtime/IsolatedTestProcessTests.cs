using System.Diagnostics;
using System.Globalization;

namespace Zlink.Framework.UnitTests;

public sealed class IsolatedTestProcessTests
{
    private const string PidFileEnvVar = "ZLINK_TEST_ISOLATED_PID_FILE";
    private const string FailProbeEnvVar = "ZLINK_TEST_ISOLATED_FAIL_PROBE";
    private const string HangProbeEnvVar = "ZLINK_TEST_ISOLATED_HANG_PROBE";

    [Fact]
    public async Task Runs_in_distinct_child_process()
    {
        var pidFile = Environment.GetEnvironmentVariable(PidFileEnvVar);
        if (pidFile is null)
        {
            var tempFile = Path.Combine(
                Path.GetTempPath(),
                $"zlink-isolated-pid-{Guid.NewGuid():N}.txt"
            );
            Environment.SetEnvironmentVariable(PidFileEnvVar, tempFile);
            try
            {
                Assert.True(
                    await IsolatedTestProcess.RunIsolatedAsync(
                        typeof(IsolatedTestProcessTests),
                        nameof(Runs_in_distinct_child_process)
                    )
                );
                var childPid = int.Parse(
                    await File.ReadAllTextAsync(tempFile),
                    CultureInfo.InvariantCulture
                );
                Assert.NotEqual(Environment.ProcessId, childPid);
            }
            finally
            {
                Environment.SetEnvironmentVariable(PidFileEnvVar, null);
                if (File.Exists(tempFile))
                    File.Delete(tempFile);
            }

            return;
        }

        Assert.False(
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(IsolatedTestProcessTests),
                nameof(Runs_in_distinct_child_process)
            )
        );
        await File.WriteAllTextAsync(
            pidFile,
            Environment.ProcessId.ToString(CultureInfo.InvariantCulture)
        );
    }

    [Fact]
    public async Task Propagates_processor_count_to_child_process()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(IsolatedTestProcessTests),
                nameof(Propagates_processor_count_to_child_process),
                processorCount: 1
            )
        )
            return;

        Assert.Equal(1, Environment.ProcessorCount);
    }

    [Fact]
    public async Task Missing_method_fails_child_process()
    {
        var exception = await Assert.ThrowsAsync<Xunit.Sdk.TrueException>(() =>
            IsolatedTestProcess.RunIsolatedAsync(
                typeof(IsolatedTestProcessTests),
                "NonExistentIsolatedMethod"
            )
        );
        Assert.Contains("No xUnit test cases discovered", exception.Message);
    }

    [Fact]
    public async Task Failing_child_test_propagates_failure_to_parent()
    {
        Environment.SetEnvironmentVariable(FailProbeEnvVar, "1");
        try
        {
            var exception = await Assert.ThrowsAsync<Xunit.Sdk.TrueException>(() =>
                IsolatedTestProcess.RunIsolatedAsync(
                    typeof(IsolatedTestProcessTests),
                    nameof(Conditional_failure_probe)
                )
            );
            Assert.Contains("intentional isolated child failure", exception.Message);
        }
        finally
        {
            Environment.SetEnvironmentVariable(FailProbeEnvVar, null);
        }
    }

    [Fact]
    public void Conditional_failure_probe()
    {
        if (Environment.GetEnvironmentVariable(FailProbeEnvVar) == "1")
            Assert.Fail("intentional isolated child failure");
    }

    [Fact]
    public async Task Hanging_child_is_killed_after_timeout_with_output_and_test_name()
    {
        var readyFile = Path.Combine(
            Path.GetTempPath(),
            $"zlink-isolated-hang-ready-{Guid.NewGuid():N}.txt"
        );
        var expire = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Environment.SetEnvironmentVariable(HangProbeEnvVar, readyFile);
        try
        {
            var runTask = IsolatedTestProcess.RunIsolatedAsync(
                typeof(IsolatedTestProcessTests),
                nameof(Conditional_hang_probe),
                expirationTask: expire.Task
            );
            var deadline = DateTime.UtcNow + IsolatedTestProcess.DefaultChildTimeout;
            while (!File.Exists(readyFile) && !runTask.IsCompleted && DateTime.UtcNow < deadline)
                await Task.Delay(10);

            Assert.True(
                File.Exists(readyFile),
                "Hanging child did not signal readiness before deadline."
            );
            expire.TrySetResult();

            var exception = await Assert.ThrowsAsync<Xunit.Sdk.FailException>(() => runTask);
            Assert.Contains(nameof(Conditional_hang_probe), exception.Message);
            Assert.Contains("hanging-child-marker", exception.Message);
        }
        finally
        {
            expire.TrySetResult();
            Environment.SetEnvironmentVariable(HangProbeEnvVar, null);
            if (File.Exists(readyFile))
                File.Delete(readyFile);
        }
    }

    [Fact]
    public async Task Conditional_hang_probe()
    {
        var readyFile = Environment.GetEnvironmentVariable(HangProbeEnvVar);
        if (!string.IsNullOrEmpty(readyFile))
        {
            Console.WriteLine("hanging-child-marker");
            Console.Out.Flush();
            await File.WriteAllTextAsync(readyFile, "ready");
            await Task.Delay(Timeout.InfiniteTimeSpan);
        }
    }

    [Fact]
    public async Task Exits_cleanly_despite_lingering_foreground_thread()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(IsolatedTestProcessTests),
                nameof(Exits_cleanly_despite_lingering_foreground_thread)
            )
        )
            return;

        using var started = new ManualResetEventSlim(false);
        var thread = new Thread(() =>
        {
            started.Set();
            Thread.Sleep(Timeout.Infinite);
        })
        {
            IsBackground = false,
            Name = "isolated-test-foreground-linger",
        };
        thread.Start();
        Assert.True(started.Wait(IsolatedTestProcess.DefaultChildTimeout));
    }

    [Fact]
    public async Task Invalid_entry_point_arguments_fail_with_reason()
    {
        var start = new ProcessStartInfo(IsolatedTestProcess.ResolveDotnetHostPath())
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add(typeof(IsolatedTestProcessTests).Assembly.Location);
        start.ArgumentList.Add("--unexpected-flag");

        using var process = Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().WaitAsync(IsolatedTestProcess.DefaultChildTimeout);

        Assert.NotEqual(0, process.ExitCode);
        Assert.Contains("Invalid isolated test runner arguments", await stderr);
        _ = await stdout;
    }
}
