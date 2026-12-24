using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    public static IEnumerable<object[]> ProbeStages() =>
        from stage in new[]
        {
            "casDone", "committed", "closingDone", "nativeGone", "decided", "removed", "released",
        }
        from close in new[] { "idle", "explicit" }
        from remote in new[] { false, true }
        from work in new[] { "request", "no-intent", "send" }
        select new object[] { close, stage, remote, work };

    [Theory]
    [MemberData(nameof(ProbeStages))]
    public async Task Probe_stage(string close, string stage, bool remote, string work)
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: close == "idle" ? IdleTimeout : null
        );
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var spotId = $"{close}-{stage}-{Guid.NewGuid():N}";
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ZLinkSpotNodeCatalog.CloseProbe = async (point, id) =>
        {
            if (point != stage || id != spotId || !reached.TrySetResult())
                return;
            await release.Task;
        };
        var reads = 0;
        host.Store.BeforeRead = _ =>
        {
            if (reached.Task.IsCompleted && !release.Task.IsCompleted)
                Interlocked.Increment(ref reads);
            return Task.CompletedTask;
        };
        try
        {
            await RunClosingStageAsync(
                host, peer ?? host, spotId, close, stage, work,
                work == "request" ? NewGeneration : work == "send" ? "handled" : "NotFound",
                reached.Task, () => release.TrySetResult()
            );
        }
        finally
        {
            output.WriteLine($"store reads while held 500 ms: {reads}");
            release.TrySetResult();
            ZLinkSpotNodeCatalog.CloseProbe = null;
        }
    }

    [Theory]
    [MemberData(nameof(Rounds))]
    public async Task Repeat_drain(int round)
    {
        if (round == 0)
            return;
        await Send_that_waits_for_a_close_ends_with_the_host("shutdown", "shutdown");
        await Send_that_waits_for_a_close_ends_with_the_host("relocation", "stale_target");
        await Send_that_waits_for_a_close_ends_with_the_host("stop", "shutdown");
    }

    public static IEnumerable<object[]> Rounds() =>
        Enumerable.Range(0, int.Parse(Environment.GetEnvironmentVariable("DIDL_ROUNDS") ?? "0") + 1)
            .Select(static round => new object[] { round });

    [Theory]
    [MemberData(nameof(Rounds))]
    public async Task Repeat_two_hosts(int round)
    {
        if (round == 0)
            return;
        foreach (var close in new[] { "idle", "explicit" })
        {
            await Work_that_meets_a_closing_instance_spot(close, "on-closing", true, "request", NewGeneration);
            await Work_that_meets_a_closing_instance_spot(close, "delete-held", true, "request", NewGeneration);
            await Work_that_meets_a_closing_instance_spot(close, "deleted", true, "request", NewGeneration);
            await Work_that_meets_a_closing_instance_spot(close, "delete-held", true, "send", "handled");
            await Messages_before_the_release_keep_their_order(true);
            await Send_after_the_release_is_only_reported(true, close == "idle");
        }
        await Work_that_meets_a_closing_instance_spot("idle", "on-closing", true, "send", "handled");
        await Work_that_meets_a_closing_instance_spot("idle", "on-closing", true, "no-intent", "NotFound");
        await Work_that_meets_a_closing_instance_spot("idle", "deleted", true, "send", "handled");
        await Work_that_meets_a_closing_instance_spot("idle", "closed", true, "request", NewGeneration);
        await Requests_around_the_idle_timeout_run_once(true, 20);
    }
}
