using System.Globalization;

namespace Zlink.Framework.UnitTests;

public sealed class IsolatedTestProcessTests
{
    private const string PidFileEnvVar = "ZLINK_TEST_ISOLATED_PID_FILE";
    private const string FailProbeEnvVar = "ZLINK_TEST_ISOLATED_FAIL_PROBE";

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
}
