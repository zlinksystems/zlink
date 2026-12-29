using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

public sealed class ShutdownObservationTests
{
    [Fact]
    public async Task HostRelocationSection14()
    {
        var clock = new ControllableTimeProvider();
        var records = new List<string>();
        var pending = true;
        await using (
            ZLinkShutdownObservation.Start(
                clock,
                items =>
                {
                    if (pending)
                    {
                        items.Add("one");
                        items.Add("two");
                    }
                },
                records.Add
            )
        )
        {
            Assert.Equal(["one, two"], records);
            clock.AdvanceMonotonic(TimeSpan.FromSeconds(29));
            Assert.Single(records);
            clock.AdvanceMonotonic(TimeSpan.FromSeconds(1));
            Assert.Equal(["one, two", "one, two"], records);
            pending = false;
            clock.AdvanceMonotonic(TimeSpan.FromSeconds(30));
            Assert.Equal(2, records.Count);
        }
        pending = true;
        clock.AdvanceMonotonic(TimeSpan.FromSeconds(30));
        Assert.Equal(2, records.Count);
    }
}
