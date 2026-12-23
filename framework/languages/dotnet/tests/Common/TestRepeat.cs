using System.Reflection;
using Xunit.Sdk;

namespace Zlink.Framework.Tests;

// For tests that run the same case again only to find a rare race, when all the runs together
// take more than 0.5 seconds. They run the case once by default; ZLINK_TEST_FULL=1 runs the
// written count. Only this class reads that variable.
internal static class TestRepeat
{
    private static readonly bool Full =
        Environment.GetEnvironmentVariable("ZLINK_TEST_FULL") == "1";

    internal static int Count(int written) => Full ? written : 1;
}

// Theory data for a method whose only parameter is the run number, starting at 1.
[AttributeUsage(AttributeTargets.Method)]
internal sealed class RepeatDataAttribute(int count) : DataAttribute
{
    public override IEnumerable<object[]> GetData(MethodInfo testMethod) =>
        Enumerable.Range(1, TestRepeat.Count(count)).Select(run => new object[] { run });
}
