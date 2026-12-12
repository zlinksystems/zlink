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

            // A drain has no typed handler, so no packet name is recorded
            // (03-message-flow-tracing.en.md:196).
            var drop = Assert.Single(
                flow.Events,
                item => item.Action == "drop" && item.Reason == "shutdown"
            );
            Assert.Null(drop.PacketName);
            Assert.Contains("owner snapshot pending", drop.ErrorMessage);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
