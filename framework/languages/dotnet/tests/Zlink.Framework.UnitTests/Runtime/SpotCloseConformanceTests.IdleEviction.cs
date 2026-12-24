using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    private static readonly TimeSpan IdleTimeout = TimeSpan.FromMilliseconds(200);

    // Spot messaging §7 and §9: work with an Instance intent that meets a closing Spot runs in the
    // next generation; other work ends with NotFound.
    [Theory]
    [InlineData("idle", "on-closing", false, "request")]
    [InlineData("idle", "on-closing", true, "request")]
    [InlineData("idle", "on-closing", false, "send")]
    [InlineData("idle", "on-closing", true, "send")]
    [InlineData("idle", "on-closing", false, "no-intent")]
    [InlineData("idle", "on-closing", true, "no-intent")]
    [InlineData("idle", "delete-held", false, "request")]
    [InlineData("idle", "delete-held", true, "request")]
    [InlineData("idle", "delete-held", false, "send")]
    [InlineData("idle", "delete-held", true, "send")]
    [InlineData("idle", "delete-held", false, "no-intent")]
    [InlineData("idle", "delete-held", true, "no-intent")]
    [InlineData("idle", "deleted", false, "request")]
    [InlineData("idle", "deleted", true, "request")]
    [InlineData("idle", "deleted", false, "send")]
    [InlineData("idle", "deleted", true, "send")]
    [InlineData("idle", "closed", false, "request")]
    [InlineData("idle", "closed", true, "request")]
    [InlineData("explicit", "on-closing", false, "request")]
    [InlineData("explicit", "on-closing", true, "request")]
    [InlineData("explicit", "on-closing", true, "send")]
    [InlineData("explicit", "on-closing", true, "no-intent")]
    [InlineData("explicit", "delete-held", false, "request")]
    [InlineData("explicit", "delete-held", true, "request")]
    [InlineData("explicit", "delete-held", false, "send")]
    [InlineData("explicit", "delete-held", true, "send")]
    [InlineData("explicit", "delete-held", false, "no-intent")]
    [InlineData("explicit", "delete-held", true, "no-intent")]
    [InlineData("explicit", "deleted", false, "request")]
    [InlineData("explicit", "deleted", true, "request")]
    public Task Work_that_meets_a_closing_instance_spot(
        string close,
        string stage,
        bool remote,
        string work
    ) => RunClosingStageAsync(close, stage, remote, work, hold: null);

    private async Task RunClosingStageAsync(
        string close,
        string stage,
        bool remote,
        string work,
        Func<SpotCloseHost, string, (Task Reached, Action Release)>? hold
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: close == "idle" ? IdleTimeout : null
        );
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var spotId = $"{close}-{stage}-{Guid.NewGuid():N}";
        var (reached, release) = hold?.Invoke(host, spotId) ?? HoldStage(host, stage, spotId);
        try
        {
            if (close == "explicit")
                host.State.HandlerMode = "closeAndReturn";
            var first = await caller.RequestInstanceAsync(spotId);
            host.State.HandlerMode = null;
            await reached.WaitAsync(Wait);
            if (stage == "closed")
                while (await ActivationCountAsync(host) != 0)
                    await Task.Delay(5);
            var authority = await host.AuthorityAsync(spotId);

            var pending = ObserveAsync(caller, spotId, work);
            var early = await Task.WhenAny(pending, Task.Delay(TimeSpan.FromSeconds(1))) == pending;
            // A send ends at submission; let it reach the owner before the Close goes on.
            if (work == "send")
                await Task.Delay(500);
            release();
            var outcome = await pending.WaitAsync(TimeSpan.FromSeconds(20));
            if (work == "send" && outcome == "submitted")
                outcome = await HandledAsync(host, "during") ? "handled" : "submitted, not handled";
            var line =
                $"@@829 close={close} stage={stage} caller={(remote ? "remote" : "local")}"
                + $" work={work} store={authority} endedWhileHeld={early}"
                + $" firstGeneration={first.Generation} -> {outcome}";
            output.WriteLine(line);

            Assert.True(
                work switch
                {
                    "send" => outcome == "handled",
                    "no-intent" => outcome.StartsWith("NotFound", StringComparison.Ordinal),
                    _ => outcome.StartsWith("reply", StringComparison.Ordinal)
                        && (
                            stage == "close-decided"
                            || !outcome.EndsWith($"={first.Generation}", StringComparison.Ordinal)
                        ),
                },
                line
            );
        }
        finally
        {
            release();
        }
    }

    private static (Task Reached, Action Release) HoldStage(
        SpotCloseHost host,
        string stage,
        string spotId
    )
    {
        switch (stage)
        {
            case "on-closing":
                host.State.HoldOnClosing = true;
                return (
                    host.State.OnClosingEntered.Task,
                    () => host.State.ReleaseOnClosing.TrySetResult()
                );
            case "closed":
                return (host.State.OnClosingEntered.Task, static () => { });
            default:
                host.Store.HoldAuthorityDeleteFor = spotId;
                host.Store.HoldAfterAuthorityDelete = stage == "deleted";
                return (
                    host.Store.AuthorityDeleteHeld.Task,
                    () => host.Store.ReleaseAuthorityDelete.TrySetResult()
                );
        }
    }

    private static ValueTask<int> ActivationCountAsync(SpotCloseHost host) =>
        host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog.CloseTransactionCountAsync();

    private static async Task<string> ObserveAsync(SpotCloseHost caller, string spotId, string work)
    {
        try
        {
            switch (work)
            {
                case "send":
                    await caller.SendInstanceAsync(spotId, "during");
                    return "submitted";
                case "no-intent":
                    return await caller.RequestAsync(spotId) switch
                    {
                        ZLinkFrameworkException error => $"{error.Kind}: {error.Message}",
                        { } other => other.ToString()!,
                        null => "null",
                    };
                default:
                    var reply = await caller.RequestInstanceAsync(spotId, "during");
                    return $"reply generation={reply.Generation}";
            }
        }
        catch (ZLinkFrameworkException error)
        {
            return $"{error.Kind}: {error.Message}";
        }
    }

    private static async Task<bool> HandledAsync(SpotCloseHost host, string marker)
    {
        for (var attempt = 0; attempt < 100; attempt++)
        {
            if (host.State.InstanceHandlerMarkers.Contains(marker))
                return true;
            await Task.Delay(20);
        }
        return false;
    }

    // Without any hold: requests that arrive around the idle timeout.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Requests_around_the_idle_timeout_are_all_answered(bool remote)
    {
        await using var host = await SpotCloseHost.StartAsync(
            spotLimit: 1000,
            instanceSpotIdleTimeout: IdleTimeout
        );
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var outcomes = new ConcurrentQueue<string>();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, _) =>
            {
                var spotId = $"natural-{index}-{Guid.NewGuid():N}";
                await caller.RequestInstanceAsync(spotId);
                await Task.Delay(TimeSpan.FromMilliseconds(150 + index % 26 * 10), _);
                var outcome = await ObserveAsync(caller, spotId, "request");
                outcomes.Enqueue(
                    outcome.StartsWith("reply", StringComparison.Ordinal)
                        ? "reply"
                        : outcome.Replace(spotId, "<spot>", StringComparison.Ordinal)
                );
            }
        );
        var summary = string.Join(
            Environment.NewLine,
            outcomes
                .GroupBy(static outcome => outcome)
                .Select(group => $"@@829 natural remote={remote} {group.Count()}x {group.Key}")
        );
        output.WriteLine(summary);
        Assert.True(outcomes.All(static outcome => outcome == "reply"), summary);
    }
}
