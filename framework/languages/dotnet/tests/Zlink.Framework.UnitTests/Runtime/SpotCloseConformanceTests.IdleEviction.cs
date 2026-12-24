using System.Collections.Concurrent;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    private static readonly TimeSpan IdleTimeout = TimeSpan.FromMilliseconds(200);
    private const string NewGeneration = "new generation";

    // Spot messaging §7 and §9: work with an Instance intent that meets a closing Spot runs once in
    // the next generation, and other work ends with NotFound. An idle Close follows the same steps
    // as an explicit one.
    [Theory]
    [InlineData("idle", "on-closing", false, "request", NewGeneration)]
    [InlineData("idle", "on-closing", true, "request", NewGeneration)]
    [InlineData("idle", "on-closing", false, "send", "handled")]
    [InlineData("idle", "on-closing", true, "send", "handled")]
    [InlineData("idle", "on-closing", false, "no-intent", "NotFound")]
    [InlineData("idle", "on-closing", true, "no-intent", "NotFound")]
    [InlineData("idle", "delete-held", false, "request", NewGeneration)]
    [InlineData("idle", "delete-held", true, "request", NewGeneration)]
    [InlineData("idle", "delete-held", false, "send", "NotFound")]
    [InlineData("idle", "delete-held", false, "no-intent", "NotFound")]
    [InlineData("idle", "deleted", false, "request", NewGeneration)]
    [InlineData("idle", "deleted", true, "request", NewGeneration)]
    [InlineData("idle", "deleted", false, "send", "handled")]
    [InlineData("idle", "deleted", true, "send", "handled")]
    [InlineData("idle", "closed", false, "request", NewGeneration)]
    [InlineData("idle", "closed", true, "request", NewGeneration)]
    [InlineData("explicit", "on-closing", false, "request", NewGeneration)]
    [InlineData("explicit", "on-closing", true, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", false, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", true, "request", NewGeneration)]
    [InlineData("explicit", "delete-held", false, "no-intent", "NotFound")]
    [InlineData("explicit", "deleted", false, "request", NewGeneration)]
    [InlineData("explicit", "deleted", true, "request", NewGeneration)]
    public async Task Work_that_meets_a_closing_instance_spot(
        string close,
        string stage,
        bool remote,
        string work,
        string expected
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: close == "idle" ? IdleTimeout : null
        );
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var spotId = $"{close}-{stage}-{Guid.NewGuid():N}";
        var (reached, release) = HoldStage(host, stage, spotId);
        try
        {
            await RunClosingStageAsync(
                host,
                peer ?? host,
                spotId,
                close,
                stage,
                work,
                expected,
                reached,
                release
            );
        }
        finally
        {
            release();
        }
    }

    // Submit and completion §4 and Spot messaging §7: a send that reaches the owner after the Close
    // released it has no result for the caller, so its loss is recorded at the owner.
    [Theory]
    [InlineData("idle")]
    [InlineData("explicit")]
    public async Task Send_dropped_after_the_close_decision_is_reported(string close)
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-close-dotnet",
            $"dropped-send-{close}-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        output.WriteLine($"Message flow file: {flowPath}");
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: close == "idle" ? IdleTimeout : null
        );
        await using var peer = await StartPeerAsync(host, registerInstanceFactory: false);
        var spotId = $"dropped-send-{Guid.NewGuid():N}";
        var (reached, release) = HoldStage(host, "delete-held", spotId);
        try
        {
            if (close == "explicit")
                host.State.HandlerMode = "closeAndReturn";
            await peer.RequestInstanceAsync(spotId);
            await reached.WaitAsync(Wait);
            await peer.SendInstanceAsync(spotId, "dropped");

            var diagnostic = await ObserveSendDiagnosticAsync(listener).WaitAsync(Wait);
            Assert.Equal("instance_spot", diagnostic.Surface);
            Assert.Equal("stale_target", diagnostic.Reason);
        }
        finally
        {
            release();
        }
        var record = Assert.Single(
            listener.ReadLines(),
            line =>
                line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                && line.Contains(spotId, StringComparison.Ordinal)
        );
        Assert.Contains("\"action\":\"drop\"", record);
        Assert.Contains("\"message_kind\":\"send\"", record);
        Assert.DoesNotContain("dropped", host.State.InstanceHandlerMarkers);
    }

    private async Task RunClosingStageAsync(
        SpotCloseHost host,
        SpotCloseHost caller,
        string spotId,
        string close,
        string stage,
        string work,
        string expected,
        Task reached,
        Action release
    )
    {
        if (close == "explicit")
            host.State.HandlerMode = "closeAndReturn";
        var first = await caller.RequestInstanceAsync(spotId);
        host.State.HandlerMode = null;
        await reached.WaitAsync(Wait);
        if (stage == "closed")
            await WaitForAuthorityAsync(host, spotId, "Missing");
        var authority = await host.AuthorityAsync(spotId);

        var pending = SubmitAsync(caller, spotId, work, "during");
        // The work meets the held stage: it ends, or it is still waiting when the Close goes on.
        await Task.WhenAny(pending, Task.Delay(TimeSpan.FromMilliseconds(500)));
        // A send ends at submission; let it reach the owner before the Close goes on.
        if (work == "send")
            await Task.Delay(TimeSpan.FromMilliseconds(500));
        release();
        var outcome = await pending.WaitAsync(TimeSpan.FromSeconds(20));
        if (outcome == "submitted")
            outcome = await HandledAsync(host, "during") ? "handled" : "submitted, not handled";
        else if (outcome == $"generation {first.Generation}")
            outcome = "old generation";
        else if (outcome.StartsWith("generation ", StringComparison.Ordinal))
            outcome = NewGeneration;
        var line =
            $"close={close} stage={stage} caller={(caller == host ? "local" : "remote")}"
            + $" work={work} store={authority} -> {outcome}";
        output.WriteLine(line);

        Assert.True(outcome.StartsWith(expected, StringComparison.Ordinal), line);
        Assert.Equal(
            expected is NewGeneration or "handled" ? 1 : 0,
            host.State.InstanceHandlerMarkers.Count(static marker => marker == "during")
        );
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        Assert.True(host.State.InstanceCloseReasons.TryPeek(out var reason));
        Assert.Equal(
            close == "idle" ? ZLinkSpotCloseReason.IdleEvicted : ZLinkSpotCloseReason.ExplicitClose,
            reason
        );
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

    private static async Task<string> SubmitAsync(
        SpotCloseHost caller,
        string spotId,
        string work,
        string marker
    )
    {
        try
        {
            switch (work)
            {
                case "send":
                    await caller.SendInstanceAsync(spotId, marker);
                    return "submitted";
                case "no-intent":
                    return await caller.RequestAsync(spotId) switch
                    {
                        ZLinkFrameworkException error => $"{error.Kind}: {error.Message}",
                        { } other => other.ToString()!,
                        null => "null",
                    };
                default:
                    var reply = await caller.RequestInstanceAsync(spotId, marker);
                    return $"generation {reply.Generation}";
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

    private static async Task WaitForAuthorityAsync(
        SpotCloseHost host,
        string spotId,
        string expected
    )
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (await host.AuthorityAsync(spotId) != expected)
            await Task.Delay(10, deadline.Token);
    }

    // Without any hold: requests that arrive around the idle timeout run once each.
    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 20)]
    [InlineData(true, 20)]
    public async Task Requests_around_the_idle_timeout_run_once(bool remote, int closingMs)
    {
        await using var host = await SpotCloseHost.StartAsync(
            spotLimit: 1000,
            instanceSpotIdleTimeout: IdleTimeout
        );
        host.State.ClosingDuration = TimeSpan.FromMilliseconds(closingMs);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = peer ?? host;
        var outcomes = new ConcurrentQueue<string>();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, token) =>
            {
                var spotId = $"around-{index}-{Guid.NewGuid():N}";
                await caller.RequestInstanceAsync(spotId);
                await Task.Delay(TimeSpan.FromMilliseconds(150 + index % 26 * 10), token);
                var outcome = await SubmitAsync(caller, spotId, "request", $"during-{index}");
                outcomes.Enqueue(
                    outcome.StartsWith("generation ", StringComparison.Ordinal)
                        ? "reply"
                        : outcome.Replace(spotId, "<spot>", StringComparison.Ordinal)
                );
            }
        );
        var closes = host.State.InstanceCloseReasons.Count(static reason =>
            reason == ZLinkSpotCloseReason.IdleEvicted
        );
        var summary =
            string.Join(
                Environment.NewLine,
                outcomes
                    .GroupBy(static outcome => outcome)
                    .Select(static group => $"{group.Count()}x {group.Key}")
            ) + $"{Environment.NewLine}idle closes: {closes}";
        output.WriteLine(summary);

        Assert.True(outcomes.All(static outcome => outcome == "reply"), summary);
        Assert.NotEqual(0, closes);
        var runs = host
            .State.InstanceHandlerMarkers.Where(static marker =>
                marker.StartsWith("during-", StringComparison.Ordinal)
            )
            .ToArray();
        Assert.Equal(400, runs.Length);
        Assert.Equal(400, runs.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task A_busy_instance_spot_is_not_closed()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        var spotId = $"busy-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);

        // A handler that runs longer than the idle timeout, then work within the idle timeout.
        host.State.OnInstanceHandler = ct => Task.Delay(IdleTimeout * 3, ct);
        Assert.Equal(
            first.Generation,
            (await host.RequestInstanceAsync(spotId, "long")).Generation
        );
        host.State.OnInstanceHandler = null;
        for (var index = 0; index < 20; index++)
        {
            Assert.Equal(
                first.Generation,
                (await host.RequestInstanceAsync(spotId, $"busy-{index}")).Generation
            );
            await Task.Delay(IdleTimeout / 10);
        }
        Assert.Empty(host.State.InstanceCloseReasons);

        await WaitForAuthorityAsync(host, spotId, "Missing");
        Assert.Equal(
            ZLinkSpotCloseReason.IdleEvicted,
            Assert.Single(host.State.InstanceCloseReasons)
        );
    }

    [Fact]
    public async Task A_failed_idle_close_does_not_stop_the_others()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        var failures = new ConcurrentQueue<Exception>();
        host.Runtime.ErrorSink.UnhandledCallbackException += failures.Enqueue;
        var failing = $"idle-fails-{Guid.NewGuid():N}";
        host.Store.ThrowAuthorityDelete = true;
        host.Store.ThrowAuthorityMutationFor = failing;
        await host.RequestInstanceAsync(failing);
        using var deadline = new CancellationTokenSource(Wait);
        while (failures.IsEmpty)
            await Task.Delay(10, deadline.Token);
        Assert.Contains("Injected authority mutation failure.", Assert.Single(failures).ToString());

        var next = $"idle-next-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(next);
        await WaitForAuthorityAsync(host, next, "Missing");
        Assert.Single(failures);
    }

    [Fact]
    public async Task Host_stop_joins_an_idle_close_and_closes_the_other_spots_itself()
    {
        await using var host = await SpotCloseHost.StartAsync(instanceSpotIdleTimeout: IdleTimeout);
        host.State.HoldOnClosing = true;
        await host.RequestInstanceAsync($"idle-stop-{Guid.NewGuid():N}");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        await host.RequestInstanceAsync($"stop-{Guid.NewGuid():N}");

        var stop = host.StopAsync();
        await Task.Delay(IdleTimeout);
        Assert.False(stop.IsCompleted);
        host.State.ReleaseOnClosing.TrySetResult();
        await stop.WaitAsync(Wait);

        Assert.Equal(
            new[] { ZLinkSpotCloseReason.IdleEvicted, ZLinkSpotCloseReason.HostShutdown },
            host.State.InstanceCloseReasons.ToArray()
        );
    }
}
