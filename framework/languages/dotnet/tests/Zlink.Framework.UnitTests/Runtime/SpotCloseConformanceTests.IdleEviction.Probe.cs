using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

// Reproduction only: uses the temporary product hook ZLinkSpotNodeCatalog.IdleCloseProbe.
public sealed partial class SpotCloseConformanceTests
{
    public static IEnumerable<object[]> ProbeStages() =>
        from stage in new[]
        {
            "close-decided",
            "sealed",
            "closing-called",
            "disposed",
            "removed",
            "released",
        }
        from remote in new[] { false, true }
        select new object[] { stage, remote };

    [Theory]
    [MemberData(nameof(ProbeStages))]
    public async Task Probe_request_during_idle_close(string stage, bool remote)
    {
        try
        {
            await RunClosingStageAsync(
                "idle",
                stage,
                remote,
                "request",
                (_, spotId) =>
                {
                    var reached = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    var release = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    ZLinkSpotNodeCatalog.IdleCloseProbe = async (point, id) =>
                    {
                        if (point != stage || id != spotId)
                            return;
                        reached.TrySetResult();
                        await release.Task;
                    };
                    return (reached.Task, () => release.TrySetResult());
                }
            );
        }
        finally
        {
            ZLinkSpotNodeCatalog.IdleCloseProbe = null;
        }
    }
}
