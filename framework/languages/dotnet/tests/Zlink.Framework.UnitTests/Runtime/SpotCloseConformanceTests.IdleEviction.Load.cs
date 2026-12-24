using System.Collections.Concurrent;
using System.Diagnostics;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    public static IEnumerable<object[]> LoadRounds() =>
        Enumerable.Range(0, int.Parse(Environment.GetEnvironmentVariable("DIDL_ROUNDS") ?? "0") + 1)
            .Select(static round => new object[] { round });

    // Every request of the load, with its time and its whole failure.
    [Theory]
    [MemberData(nameof(LoadRounds))]
    public async Task Load_of_remote_requests(int round)
    {
        if (round == 0)
            return;
        await using var host = await SpotCloseHost.StartAsync(
            spotLimit: 1000,
            instanceSpotIdleTimeout: IdleTimeout
        );
        host.State.ClosingDuration = TimeSpan.FromMilliseconds(round % 2 * 20);
        await using var peer = await StartPeerAsync(host, registerInstanceFactory: false);
        var caller = round % 4 < 2 ? peer : host;
        var failures = new ConcurrentQueue<string>();
        var clock = Stopwatch.StartNew();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, token) =>
            {
                var spotId = $"load-{index}-{Guid.NewGuid():N}";
                foreach (var step in new[] { "first", "second" })
                {
                    var started = clock.ElapsedMilliseconds;
                    try
                    {
                        await caller.RequestInstanceAsync(spotId, step);
                    }
                    catch (ZLinkFrameworkException error)
                    {
                        failures.Enqueue(
                            $"@@LOAD round={round} index={index} {step} at={started}"
                                + $" took={clock.ElapsedMilliseconds - started} kind={error.Kind}"
                                + $" code={error.FrameworkFailureCode}"
                                + $" store={await host.AuthorityAsync(spotId)}"
                                + $" {error.Message.Replace(spotId, "<spot>")}"
                        );
                        return;
                    }
                    if (step == "first")
                        await Task.Delay(TimeSpan.FromMilliseconds(150 + index % 26 * 10), token);
                }
            }
        );
        output.WriteLine(
            $"@@LOAD round={round} total={clock.ElapsedMilliseconds} failures={failures.Count}"
        );
        Assert.True(failures.IsEmpty, string.Join(Environment.NewLine, failures));
    }

    // The same load for the explicit Close of the Spot context: every handler closes its Spot.
    [Theory]
    [MemberData(nameof(LoadRounds))]
    public async Task Explicit_load_of_requests(int round)
    {
        if (round == 0)
            return;
        await using var host = await SpotCloseHost.StartAsync(spotLimit: 1000);
        host.State.HandlerMode = "closeAndReturn";
        await using var peer = await StartPeerAsync(host, registerInstanceFactory: false);
        var caller = round % 2 == 0 ? peer : host;
        var failures = new ConcurrentQueue<string>();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, _) =>
            {
                var spotId = $"explicit-{index}-{Guid.NewGuid():N}";
                for (var step = 0; step < 4; step++)
                    try
                    {
                        await caller.RequestInstanceAsync(spotId, $"step-{step}");
                    }
                    catch (ZLinkFrameworkException error)
                    {
                        failures.Enqueue($"{error.Kind}");
                    }
            }
        );
        var summary = string.Join(
            ' ',
            failures.GroupBy(static kind => kind).Select(static kind => $"{kind.Key}={kind.Count()}")
        );
        output.WriteLine(
            $"@@LOAD explicit round={round} caller={(round % 2 == 0 ? "remote" : "local")} requests=1600 failed: {summary}"
        );
        Assert.True(failures.IsEmpty, summary);
    }
}
