namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    /// <summary>
    /// An unfinished runtime drain is recorded as a drop at the default Errors
    /// level too (06-observability/03-message-flow-tracing.en.md:239-246), not
    /// only when message-flow tracing is on.
    /// </summary>
    [Theory]
    [InlineData(ZLinkDiagnosticsLevel.Normal)]
    [InlineData(ZLinkDiagnosticsLevel.Errors)]
    public async Task Unfinished_drain_is_recorded_as_a_drop(ZLinkDiagnosticsLevel level)
    {
        using var flow = new CapturingMessageFlowObserver();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            messageFlowObserver: flow,
            messageFlowMode: level
        );
        try
        {
            runtime.TraceUnfinishedDrain("owner snapshot pending");

            var drop = Assert.Single(flow.Events, item => item.Action == "drop");
            Assert.Equal("runtime-drain", drop.PacketName);
            Assert.Equal("shutdown", drop.Reason);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
