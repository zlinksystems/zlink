using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.ActorDestroyAcceptance;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>Temporary probe, not part of the change.</summary>
public sealed class EntrySpotGateProbe
{
    private static readonly object Gate = new();

    private static void Say(string text)
    {
        if (Environment.GetEnvironmentVariable("PROBE_OUT") is { } path)
            lock (Gate)
                File.AppendAllText(path, "@@P " + text + "\n");
    }

    private static async Task<string> ResultAsync(Func<Task> call)
    {
        var started = Stopwatch.GetTimestamp();
        string result;
        try
        {
            await call();
            result = "ok";
        }
        catch (ZLinkFrameworkException failure)
        {
            result = failure.Kind.ToString();
        }
        catch (Exception failure)
        {
            result = failure.GetType().Name;
        }
        return $"{result} {Stopwatch.GetElapsedTime(started).TotalSeconds:F1}s";
    }

    // Does the callback of a creation whose deadline passed in the queue still run?
    [Theory]
    [InlineData("outside")]
    [InlineData("other-actor")]
    public async Task Callback_of_a_creation_that_timed_out(string creator)
    {
        await using var host = await DestroyHost.StartAsync();
        await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        var ran = 0;
        string? result = null;
        await host.RunInTurnAsync(
            "handler",
            async () =>
            {
                host.Probe.OnCreate = () =>
                {
                    ran++;
                    return Task.CompletedTask;
                };
                Task creating;
                using (ExecutionContext.SuppressFlow())
                    creating = Task.Run(() =>
                        host.RunInTurnAsync(
                            creator,
                            async () =>
                                result = await ResultAsync(async () =>
                                    await host
                                        .Actors.Create("probe-late", DestroyHost.ActorType)
                                        .InMesh(DestroyHost.Mesh)
                                        .Timeout(TimeSpan.FromMilliseconds(500))
                                        .Async()
                                )
                        )
                    );
                await creating;
            }
        );
        await host.RunInTurnAsync("handler", () => Task.CompletedTask);
        Say($"creation by {creator} timed out in the queue: {result}, callback ran later={ran}");
    }
}
