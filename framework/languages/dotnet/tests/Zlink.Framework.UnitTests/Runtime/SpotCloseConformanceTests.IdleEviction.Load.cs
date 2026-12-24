using System.Collections.Concurrent;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    public static IEnumerable<object[]> LoadRounds() =>
        Enumerable.Range(0, int.Parse(Environment.GetEnvironmentVariable("DIDL_ROUNDS") ?? "0") + 1)
            .Select(static round => new object[] { round });

    [Theory]
    [MemberData(nameof(LoadRounds))]
    public Task Load_of_idle_closes(int round) => RunLoadAsync(round, idle: true);

    [Theory]
    [MemberData(nameof(LoadRounds))]
    public Task Explicit_load_of_closes(int round) => RunLoadAsync(round, idle: false);

    // Requests and sends that meet closing Spots. Every request is answered, and every accepted
    // send either runs once or leaves one record.
    private async Task RunLoadAsync(int round, bool idle)
    {
        if (round == 0)
            return;
        using var listener = StartFlowFile($"load-{round}");
        await using var host = await SpotCloseHost.StartAsync(
            spotLimit: 1000,
            instanceSpotIdleTimeout: idle ? IdleTimeout : null
        );
        host.State.ClosingDuration = TimeSpan.FromMilliseconds(round % 2 * 20);
        if (!idle)
            host.State.HandlerMode = "closeAndReturn";
        await using var peer = await StartPeerAsync(host, registerInstanceFactory: false);
        var caller = round % 4 < 2 ? peer : host;
        var failures = new ConcurrentQueue<string>();
        var failed = new ConcurrentQueue<string>();
        var sent = new ConcurrentDictionary<string, string>();
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 400),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (index, token) =>
            {
                var spotId = $"load-{index}-{Guid.NewGuid():N}";
                for (var step = 0; step < (idle ? 2 : 4); step++)
                {
                    try
                    {
                        if (step % 2 == 1 && index % 2 == 1)
                        {
                            var marker = $"send-{index}-{step}";
                            await caller.SendInstanceAsync(spotId, marker);
                            sent[marker] = spotId;
                        }
                        else
                            await caller.RequestInstanceAsync(spotId, $"request-{index}-{step}");
                    }
                    catch (ZLinkFrameworkException error)
                    {
                        output.WriteLine(
                            $"@@ERR {spotId} step={step} {DateTime.UtcNow:HH:mm:ss.fff} "
                                + error.ToString().ReplaceLineEndings(" | ")
                        );
                        failed.Enqueue(spotId);
                        failures.Enqueue($"step{step % 2}:{(step % 2 == 1 && index % 2 == 1 ? "send" : "request")}:{error.Kind}");
                    }
                    if (idle && step == 0)
                        await Task.Delay(TimeSpan.FromMilliseconds(150 + index % 26 * 10), token);
                }
            }
        );
        var waited = System.Diagnostics.Stopwatch.StartNew();
        string[] missing;
        do
        {
            await Task.Delay(100);
            var handled = host.State.InstanceHandlerMarkers.ToHashSet(StringComparer.Ordinal);
            missing = sent.Keys.Where(marker => !handled.Contains(marker)).ToArray();
        } while (missing.Length != 0 && waited.Elapsed < TimeSpan.FromSeconds(8));
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var drops = listener
            .ReadLines()
            .Where(static line =>
                line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                && line.Contains("\"message_kind\":\"send\"", StringComparison.Ordinal)
            )
            .ToArray();
        var silent = missing.Count(marker =>
            !drops.Any(line => line.Contains(sent[marker], StringComparison.Ordinal))
        );
        var twice = host
            .State.InstanceHandlerMarkers.GroupBy(static marker => marker)
            .Count(static marker => marker.Count() > 1);
        var summary =
            $"@@LOAD {(idle ? "idle" : "explicit")} caller={(caller == host ? "local" : "remote")} closing={round % 2 * 20}ms"
            + $" sent={sent.Count} reported={missing.Length - silent} silent={silent} twice={twice} failed:"
            + string.Concat(failures.GroupBy(static kind => kind).Select(static kind => $" {kind.Key}={kind.Count()}"));
        output.WriteLine(summary);
        foreach (
            var line in listener
                .ReadLines()
                .Where(line => failed.Any(id => line.Contains(id, StringComparison.Ordinal)))
                .TakeLast(40)
        )
            output.WriteLine($"@@FLOW {line}");
        Assert.True(failures.IsEmpty && silent == 0 && twice == 0, summary);
    }
}
