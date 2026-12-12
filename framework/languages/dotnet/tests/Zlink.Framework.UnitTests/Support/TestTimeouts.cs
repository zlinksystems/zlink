namespace Zlink.Framework.UnitTests;

internal static class TestTimeouts
{
    // Safety bound for a hung await only; no assertion may depend on elapsed time.
    internal static readonly TimeSpan Hang = TimeSpan.FromSeconds(30);
}
