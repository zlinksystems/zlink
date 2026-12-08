namespace Zlink.Framework.UnitTests;

internal sealed class TestClock : TimeProvider
{
    internal TestClock(DateTimeOffset? now = null)
    {
        Now = now ?? DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
    }

    internal DateTimeOffset Now { get; set; }

    public override DateTimeOffset GetUtcNow() => Now;
}
