using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.ActorDestroyAcceptance;

/// <summary>Temporary: which of the two turns is visible where (not part of the change).</summary>
public sealed class ActorDestroyTurnProbe(ITestOutputHelper output)
{
    private static string Seen(DestroyHost host, ZLinkActorRuntimeState state) =>
        $"actorTurn={state.CurrentDispatch is not null} "
        + $"spotTurn={ZLinkEntrySpotActivation.CurrentTurnOf(host.Node.RoutingId) is not null} "
        + $"serialTurn={ZLinkSerialTurn.Current is not null} "
        + $"ambientSpot={ZLinkSpotAmbientContext.CurrentOrDefault is not null}";

    private static readonly object Gate = new();

    private void Say(string text)
    {
        output.WriteLine(text);
        if (Environment.GetEnvironmentVariable("PROBE_OUT") is { } path)
            lock (Gate)
                File.AppendAllText(path, "@@P " + text + "\n");
    }

    private static async Task<string> ResultAsync(Task<ZLinkActorCreateResult> call)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        string result;
        try
        {
            result = (await call).GetType().Name;
        }
        catch (ZLinkFrameworkException failure)
        {
            result = failure.Kind.ToString();
        }
        var slow = System.Diagnostics.Stopwatch.GetElapsedTime(started) > TimeSpan.FromSeconds(3);
        return result + (slow ? " (slow)" : "");
    }

    [Theory]
    [InlineData("create")]
    [InlineData("publish")]
    [InlineData("timer")]
    [InlineData("own-dispatch-create")]
    public async Task Spot_callback_started_from_an_Actor_turn(string start)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        var destroyed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerEnded = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? callback = null;

        async Task InCallback()
        {
            Say($"{start} callback, handler active: {Seen(host, state)}");
            await host.DestroyAsync("manager", target);
            destroyed.SetResult();
            await handlerEnded.Task;
            Say($"{start} callback, handler ended: {Seen(host, state)}");
            Say($"{start} callback GetOrCreate: {await ResultAsync(host.GetOrCreateAsync())}");
        }

        async Task InHandler()
        {
            Say($"{start} handler: {Seen(host, state)}");
            callback = host.RunInTurnAsync(
                start switch
                {
                    "publish" => "handler",
                    "timer" => "timer",
                    _ => "callback",
                },
                InCallback
            );
            await Task.WhenAny(destroyed.Task, callback).WaitAsync(DestroyHost.Limit);
            if (start is "create" or "own-dispatch-create")
                Say($"{start} handler GetOrCreate: {await ResultAsync(host.GetOrCreateAsync())}");
        }

        if (start == "own-dispatch-create")
            await state.ExecuteDispatchAsync(async _ => await InHandler(), CancellationToken.None);
        else
            await host.RunInTurnAsync("own", InHandler);
        // The reply can leave before the turn ends, so wait for the Actor's mailbox itself.
        await Task.Delay(100);
        handlerEnded.SetResult();
        var failure = await Record.ExceptionAsync(() => callback!.WaitAsync(2 * DestroyHost.Limit));
        Say($"{start} callback ended: {failure?.GetType().Name ?? "ok"} {failure?.Message}");
    }

    [Theory]
    [InlineData("own")]
    [InlineData("other-actor")]
    [InlineData("outside")]
    public async Task Create_callback_while_a_Spot_handler_holds_the_gate(string creator)
    {
        await using var host = await DestroyHost.StartAsync();
        await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? creating = null;
        await host.RunInTurnAsync(
            "handler",
            async () =>
            {
                using (ExecutionContext.SuppressFlow())
                    creating = Task.Run(() =>
                        host.RunInTurnAsync(
                            creator,
                            () =>
                                host.RunInTurnAsync(
                                    "callback",
                                    () =>
                                    {
                                        ran.TrySetResult();
                                        return Task.CompletedTask;
                                    }
                                )
                        )
                    );
                await Task.WhenAny(ran.Task, Task.Delay(1000));
                Say($"gate held, created by {creator}: callback ran={ran.Task.IsCompleted}");
            }
        );
        await creating!.WaitAsync(DestroyHost.Limit);
        Say($"gate free, created by {creator}: callback ran={ran.Task.IsCompleted}");
    }

    [Fact]
    public async Task Actor_handler_started_from_a_Spot_turn()
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        await host.RunInTurnAsync(
            "handler",
            async () =>
            {
                Say($"reverse spot turn: {Seen(host, state)}");
                var destroyed = new TaskCompletionSource();
                var handler = host.RequestActorAsync(
                    DestroyHost.Target,
                    async () =>
                    {
                        Say($"reverse actor handler: {Seen(host, state)}");
                        await host.DestroyAsync("manager", target);
                        destroyed.SetResult();
                    }
                );
                await destroyed.Task.WaitAsync(DestroyHost.Limit);
                await handler.WaitAsync(DestroyHost.Limit);
                Say($"reverse spot GetOrCreate: {await ResultAsync(host.GetOrCreateAsync())}");
            }
        );
    }

    [Theory]
    [InlineData("context")]
    [InlineData("manager")]
    public async Task Joined_callback_runs_in_both_turns(string api)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = new TaskCompletionSource<Task<string>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var room = await host
            .Runtime.Services.GetRequiredService<IZLinkSpotManager>()
            .Create(DestroyHost.RoomType)
            .InMesh(DestroyHost.Mesh)
            .Async();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        DestroyActor.OnCompleted = () =>
        {
            entered.SetResult();
            return Task.CompletedTask;
        };
        await host.RunInTurnAsync(
            "own",
            () =>
            {
                state.Actor!.Context.JoinSpot(room.Spot.SpotId).Defer();
                return Task.CompletedTask;
            }
        );
        await entered.Task.WaitAsync(DestroyHost.Limit);
        Assert.NotNull(state.LiveActivation);
        DestroyActor.OnCompleted = async () =>
            Say($"joined OnJoinCompleted: {Seen(host, state)} GetOrCreate="
                + await ResultAsync(host.GetOrCreateAsync()));
        DestroyEntry.OnJoined = async () =>
        {
            Say($"joined callback: {Seen(host, state)}");
            await host.DestroyAsync(api, target);
            Say($"joined callback GetOrCreate: {await ResultAsync(host.GetOrCreateAsync())}");
            Say($"joined callback Create: {await ResultAsync(host.CreateOnlyAsync())}");
            joined.SetResult(LaterAsync());
            async Task<string> LaterAsync()
            {
                await returned.Task;
                return $"{Seen(host, state)} GetOrCreate={await ResultAsync(host.GetOrCreateAsync())}";
            }
        };
        await host.RunInTurnAsync(
            "own",
            () =>
            {
                state.Actor!.Context.JoinEntrySpot(Contracts.Messaging.ZLinkMessage.Empty).Defer();
                return Task.CompletedTask;
            }
        );
        var later = await joined.Task.WaitAsync(DestroyHost.Limit);
        await DestroyHost.UntilAsync(() => Task.FromResult(!state.IsTeardownPending));
        returned.SetResult();
        Say($"joined work after the turn: {await later.WaitAsync(2 * DestroyHost.Limit)}");
        Say($"joined OnJoinCompleted ran: {DestroyActor.OnCompleted is null}");
        DestroyActor.OnCompleted = null;
    }
}
