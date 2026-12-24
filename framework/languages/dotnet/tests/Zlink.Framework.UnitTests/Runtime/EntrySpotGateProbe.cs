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

    // A Spot turn waits for a handler that waits for a creation on the same Entry Spot.
    [Theory]
    [InlineData("handler", "entry-actor")]
    [InlineData("timer", "entry-actor")]
    [InlineData("callback", "entry-actor")]
    [InlineData("handler", "room")]
    [InlineData("handler", "room-actor")]
    public async Task Spot_turn_waits_for_a_handler_that_creates(string turn, string via)
    {
        await using var host = await DestroyHost.StartAsync(requestTimeout: TimeSpan.FromSeconds(3));
        await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        if (via == "room-actor")
            await host.EnterRoomAsync();
        string? inner = null;
        var innerEnd = new TaskCompletionSource();
        string? outer = null;
        await host.RunInTurnAsync(
            turn,
            async () =>
                outer = await ResultAsync(() =>
                    host.RunInTurnAsync(
                        via switch
                        {
                            "entry-actor" => "other-actor",
                            "room" => "room",
                            _ => "own",
                        },
                        async () =>
                        {
                            inner = await ResultAsync(() => host.CreateAsync("probe-new"));
                            innerEnd.TrySetResult();
                        }
                    )
                )
        );
        await innerEnd.Task.WaitAsync(TimeSpan.FromSeconds(20));
        Say($"spot {turn} awaits {via} that awaits create: spot saw {outer}, creator saw {inner}");
        Say(
            $"spot {turn} via {via}, create again: {await ResultAsync(() => host.GetOrCreateAsync("probe-new"))}"
        );
    }

    // Both create the same id: the creator started first, then the Spot turn joins it.
    [Theory]
    [InlineData("other-actor")]
    [InlineData("outside")]
    public async Task Spot_turn_joins_a_creation_started_elsewhere(string creator)
    {
        await using var host = await DestroyHost.StartAsync(requestTimeout: TimeSpan.FromSeconds(3));
        await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        string? first = null;
        string? second = null;
        Task? creating = null;
        await host.RunInTurnAsync(
            "handler",
            async () =>
            {
                var made = host.Probe.Created;
                using (ExecutionContext.SuppressFlow())
                    creating = Task.Run(() =>
                        host.RunInTurnAsync(
                            creator,
                            async () =>
                                first = await ResultAsync(() => host.GetOrCreateAsync("probe-new"))
                        )
                    );
                await DestroyHost.UntilAsync(() =>
                    Task.FromResult(Volatile.Read(ref host.Probe.Created) > made)
                );
                second = await ResultAsync(() => host.GetOrCreateAsync("probe-new"));
            }
        );
        var end = await ResultAsync(() => creating!.WaitAsync(TimeSpan.FromSeconds(20)));
        Say($"join of a creation by {creator}: spot saw {second}, creator saw {first} ({end})");
    }

    [Theory]
    [InlineData("handler")]
    [InlineData("callback")]
    public async Task Spot_turn_destroys_an_Actor_whose_handler_creates(string turn)
    {
        await using var host = await DestroyHost.StartAsync(requestTimeout: TimeSpan.FromSeconds(3));
        await host.CreateAsync(DestroyHost.Target);
        var other = await host.CreateAsync(DestroyHost.Other);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string? inner = null;
        string? destroy = null;
        Task? creating = null;
        await host.RunInTurnAsync(
            turn,
            async () =>
            {
                using (ExecutionContext.SuppressFlow())
                    creating = Task.Run(() =>
                        host.RunInTurnAsync(
                            "other-actor",
                            async () =>
                            {
                                started.SetResult();
                                inner = await ResultAsync(() => host.CreateAsync("probe-new"));
                            }
                        )
                    );
                await started.Task;
                destroy = await ResultAsync(() => host.DestroyAsync("manager", other));
            }
        );
        var end = await ResultAsync(() => creating!.WaitAsync(TimeSpan.FromSeconds(20)));
        Say($"spot {turn} destroys the creator: destroy {destroy}, creator saw {inner} ({end})");
    }

    // Does an Entry Spot turn ever suspend (release its gate) while it waits?
    [Fact]
    public async Task Entry_turn_while_it_waits()
    {
        await using var host = await DestroyHost.StartAsync();
        await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        await host.RunInTurnAsync(
            "handler",
            async () =>
            {
                var turn = ZLinkSerialTurn.Current!;
                var before = turn.Suspended;
                await host.RunInTurnAsync("room", () => Task.CompletedTask);
                Say(
                    $"create User Spot in turn: same turn={ReferenceEquals(turn, ZLinkSerialTurn.Current)} suspended={before.IsCompleted || !ReferenceEquals(before, turn.Suspended)}"
                );
                await host.RequestActorAsync(DestroyHost.Other);
                Say(
                    $"request Actor in turn: same turn={ReferenceEquals(turn, ZLinkSerialTurn.Current)} suspended={before.IsCompleted || !ReferenceEquals(before, turn.Suspended)}"
                );
                foreach (var name in new[] { "create", "worker" })
                {
                    var result = await ResultAsync(async () =>
                    {
                        if (name == "create")
                            await host.Actors.Create("probe-yield", DestroyHost.ActorType).Yield();
                        else
                            await host.Probe.Entry.Context.RunCpuWorker(_ => 1).Yield();
                    });
                    Say(
                        $"{name} Yield in turn: {result}, same turn={ReferenceEquals(turn, ZLinkSerialTurn.Current)} suspended={before.IsCompleted || !ReferenceEquals(before, turn.Suspended)}"
                    );
                }
            }
        );
    }
}
