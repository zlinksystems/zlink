using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.ActorDestroyAcceptance;

/// <summary>
/// Actor model §6.8, §6.5 and §9 on the owner node: every destroy returns the result of its
/// Closing CAS, and the remaining steps belong to the one destroy that runs them.
/// </summary>
public sealed class ActorDestroyAcceptanceTests
{
    public static TheoryData<string, string> SpotTurns => Combine("callback", "handler", "timer");

    public static TheoryData<string, string> OtherPlaces =>
        Combine("other-actor", "room", "outside");

    [Theory]
    [MemberData(nameof(SpotTurns))]
    public async Task Destroy_from_an_Entry_Spot_turn_returns_after_Closing(string turn, string api)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        var delete = host.Store.Delete = new StoreStep();
        Task? disconnected = null;

        await host.RunInTurnAsync(
                turn,
                async () =>
                {
                    disconnected = await host.DisconnectAsync(DestroyHost.Target);
                    await Bounded(host.DestroyAsync(api, target));
                    Assert.Equal("closing", await host.AuthorityAsync());
                    Assert.Empty(host.Probe.Disconnected);
                    Assert.False(delete.Started.Task.IsCompleted);
                }
            )
            .WaitAsync(DestroyHost.Limit);

        await Bounded(disconnected!);
        Assert.Equal(DestroyHost.Target, Assert.Single(host.Probe.Disconnected));
        await Bounded(delete.Started.Task);
        delete.Release.SetResult();
        await host.WaitForDestroyEndAsync();
        Assert.Equal("missing", await host.AuthorityAsync());
        Assert.Empty(host.Failures);
    }

    [Theory]
    [InlineData("closing")]
    [InlineData("callback")]
    [InlineData("handler")]
    [InlineData("timer")]
    [InlineData("own")]
    public async Task Remaining_steps_run_after_the_turn_that_started_the_destroy(string turn)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        var other = await host.CreateAsync(DestroyHost.Other);
        var delete = host.Store.Delete = new StoreStep();

        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    await Bounded(host.DestroyAsync("manager", target));
                    // A later destroy from outside runs every step while this turn is still open.
                    await Outside(async () =>
                    {
                        await host.DestroyAsync("manager", other);
                        await host.WaitForDestroyEndAsync(DestroyHost.Other);
                    });
                    Assert.Equal("missing", await host.AuthorityAsync(DestroyHost.Other));
                    Assert.False(delete.Started.Task.IsCompleted);
                }
            )
        );

        await Bounded(delete.Started.Task);
        delete.Release.SetResult();
        await host.WaitForDestroyEndAsync();
        Assert.Equal("missing", await host.AuthorityAsync());
    }

    [Theory]
    [InlineData("callback", false)]
    [InlineData("handler", false)]
    [InlineData("timer", false)]
    [InlineData("own", false)]
    [InlineData("callback", true)]
    [InlineData("handler", true)]
    [InlineData("timer", true)]
    [InlineData("own", true)]
    public async Task The_turn_that_called_destroy_cannot_create_the_ActorId(string turn, bool join)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        var delete = host.Store.Delete = new StoreStep();
        Task<ZLinkActorCreateResult>? waiting = null;

        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    if (join)
                        await Outside(() => host.DestroyAsync("manager", target));
                    // Outside the Actor's own turn, that destroy continues to its last step.
                    if (join && turn != "own")
                        await Bounded(delete.Started.Task);
                    await Bounded(host.DestroyAsync("context", target));

                    host.Store.LaterReads = null;
                    var create = await Refused(host.CreateOnlyAsync());
                    var getOrCreate = await Refused(host.GetOrCreateAsync());
                    Assert.Equal(0, host.Store.Reads);
                    Assert.Equal(ZLinkFrameworkErrorKind.AlreadyExists, create.Kind);
                    Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, getOrCreate.Kind);
                    Assert.All(
                        new[] { create, getOrCreate },
                        failure =>
                            Assert.Contains(
                                "destroyed in this turn and can be created again after the turn ends",
                                failure.Message
                            )
                    );

                    // A call outside the turn waits for the end of the destroy.
                    await Outside(async () =>
                    {
                        waiting = host.GetOrCreateAsync();
                        await DestroyHost.UntilAsync(() =>
                            Task.FromResult(waiting.IsCompleted || host.Store.Reads >= 3)
                        );
                        Assert.False(waiting.IsCompleted);
                    });
                }
            )
        );

        await Bounded(delete.Started.Task);
        Assert.False(waiting!.IsCompleted);
        delete.Release.SetResult();
        var next = Assert.IsType<ZLinkActorCreateResult.Created>(
            await waiting.WaitAsync(DestroyHost.Limit)
        );
        Assert.True(next.Actor.ObjectGeneration > target.ObjectGeneration);
        await Bounded(host.RequestActorAsync(DestroyHost.Target));
    }

    /// <summary>
    /// A joined callback runs in a Spot turn of the Entry Spot and in the Actor's Join turn. The
    /// teardown waits for both, and the completion callback still runs in the second one.
    /// </summary>
    [Theory]
    [InlineData("context")]
    [InlineData("manager")]
    public async Task A_destroy_called_in_both_turns_belongs_to_both(string api)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        var failures = new List<ExceptionDispatchInfo>();
        ZLinkSerialTurn? spotTurn = null;
        object? actorTurn = null;

        await Bounded(
            host.ReturnToEntrySpotAsync(
                () =>
                    Captured(async () =>
                    {
                        spotTurn = ZLinkEntrySpotActivation.CurrentTurnOf(host.Node.RoutingId);
                        actorTurn = state.CurrentDispatch;
                        Assert.NotNull(spotTurn);
                        Assert.NotNull(actorTurn);
                        await Bounded(host.DestroyAsync(api, target));
                        await AssertRefusedAsync(host);
                    }),
                () =>
                    Captured(async () =>
                    {
                        // The Spot turn ended. The Actor's turn is the same one.
                        Assert.True(spotTurn!.Item.Completion.IsCompleted);
                        Assert.Null(ZLinkEntrySpotActivation.CurrentTurnOf(host.Node.RoutingId));
                        Assert.Same(actorTurn, state.CurrentDispatch);
                        await AssertRefusedAsync(host);
                    })
            )
        );

        failures.FirstOrDefault()?.Throw();
        var next = Assert.IsType<ZLinkActorCreateResult.Created>(
            await host.GetOrCreateAsync().WaitAsync(DestroyHost.Limit)
        );
        Assert.True(next.Actor.ObjectGeneration > target.ObjectGeneration);
        Assert.Empty(host.Failures);

        // The callbacks end normally, so the test and not the runtime reports a failure.
        async Task Captured(Func<Task> work)
        {
            try
            {
                await work();
            }
            catch (Exception failure)
            {
                failures.Add(ExceptionDispatchInfo.Capture(failure));
            }
        }
    }

    [Theory]
    [MemberData(nameof(OtherPlaces))]
    public async Task Destroy_from_another_place_returns_after_Closing(string place, string api)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        var delete = host.Store.Delete = new StoreStep();

        await Bounded(
            host.RunInTurnAsync(
                place,
                async () =>
                {
                    await Bounded(host.DestroyAsync(api, target));
                    Assert.Equal("closing", await host.AuthorityAsync());
                    // The remaining steps do not wait for the end of this work.
                    await Bounded(delete.Started.Task);
                    // A second destroy joins the accepted one, and does not run its steps again.
                    await Bounded(host.DestroyAsync("manager", target));
                    delete.Release.SetResult();
                    await host.WaitForDestroyEndAsync();
                }
            )
        );

        Assert.Equal("missing", await host.AuthorityAsync());
        Assert.False(await host.Actors.DestroyAsync(target));
        Assert.Empty(host.Failures);
    }

    [Fact]
    public async Task Create_from_another_place_returns_AlreadyExists_while_destroy_is_closing()
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        await host.CreateAsync(DestroyHost.Other);
        var delete = host.Store.Delete = new StoreStep();
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var leaveTurn = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var destroy = host.RunInTurnAsync(
            "other-actor",
            async () =>
            {
                await Bounded(host.DestroyAsync("manager", target));
                closing.TrySetResult();
                await Bounded(delete.Started.Task);
                await Bounded(leaveTurn.Task);
            }
        );

        try
        {
            await Bounded(closing.Task);
            await Bounded(delete.Started.Task);
            var laterRead = host.Store.LaterReads = new StoreStep();
            var create = host.CreateOnlyAsync();
            var first = await Task.WhenAny(create, laterRead.Started.Task)
                .WaitAsync(DestroyHost.Limit);
            Assert.Same(create, first);
            Assert.Equal(ZLinkFrameworkErrorKind.AlreadyExists, (await Refused(create)).Kind);
        }
        finally
        {
            host.Store.LaterReads?.Release.TrySetResult();
            delete.Release.TrySetResult();
            leaveTurn.TrySetResult();
            await destroy.WaitAsync(DestroyHost.Limit);
            await host.WaitForDestroyEndAsync();
        }
    }

    [Fact]
    public async Task Different_actor_type_returns_TypeMismatch_in_each_authority_state()
    {
        await using var host = await DestroyHost.StartAsync();
        var actor = await host.CreateAsync(DestroyHost.Target);

        await AssertTypeMismatchAsync(
            host.Actors.Create(actor.ActorId, "other-type")
                .InMesh(DestroyHost.Mesh)
                .Async()
                .AsTask()
        );
        await AssertTypeMismatchAsync(
            host.Actors.GetOrCreate(actor.ActorId, "other-type")
                .InMesh(DestroyHost.Mesh)
                .Async()
                .AsTask()
        );

        var delete = host.Store.Delete = new StoreStep();
        try
        {
            await Bounded(host.DestroyAsync("manager", actor));
            await Bounded(delete.Started.Task);
            await AssertTypeMismatchAsync(
                host.Actors.Create(actor.ActorId, "other-type")
                    .InMesh(DestroyHost.Mesh)
                    .Async()
                    .AsTask()
            );
            await AssertTypeMismatchAsync(
                host.Actors.GetOrCreate(actor.ActorId, "other-type")
                    .InMesh(DestroyHost.Mesh)
                    .Async()
                    .AsTask()
            );
        }
        finally
        {
            delete.Release.TrySetResult();
            await host.WaitForDestroyEndAsync();
        }

        var createCallbackEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCreateCallback = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Probe.OnCreate = async () =>
        {
            createCallbackEntered.TrySetResult();
            await releaseCreateCallback.Task;
        };
        var creating = host.CreateOnlyAsync("creating-actor");
        try
        {
            await Bounded(createCallbackEntered.Task);
            await AssertTypeMismatchAsync(
                host.Actors.Create("creating-actor", "other-type")
                    .InMesh(DestroyHost.Mesh)
                    .Async()
                    .AsTask()
            );
            await AssertTypeMismatchAsync(
                host.Actors.GetOrCreate("creating-actor", "other-type")
                    .InMesh(DestroyHost.Mesh)
                    .Async()
                    .AsTask()
            );
        }
        finally
        {
            releaseCreateCallback.TrySetResult();
        }

        Assert.IsType<ZLinkActorCreateResult.Created>(await creating.WaitAsync(DestroyHost.Limit));
    }

    [Theory]
    [InlineData("callback")]
    [InlineData("handler")]
    [InlineData("timer")]
    [InlineData("own")]
    [InlineData("outside")]
    public async Task Every_caller_receives_a_Closing_failure_and_the_Actor_keeps_working(
        string turn
    )
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        await host.RequestActorAsync(DestroyHost.Target);
        var closing = host.Store.Closing = new StoreStep(
            new InvalidOperationException("Injected Closing failure.")
        );

        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    var started = host.DestroyAsync("context", target);
                    await Bounded(closing.Started.Task);
                    var joined = host.DestroyAsync("manager", target);
                    Task? outside = null;
                    await Outside(() =>
                    {
                        outside = host.DestroyAsync("context", target);
                        return Task.CompletedTask;
                    });
                    closing.Release.SetResult();

                    var failures = new[]
                    {
                        await Assert.ThrowsAnyAsync<Exception>(() => Bounded(started)),
                        await Assert.ThrowsAnyAsync<Exception>(() => Bounded(joined)),
                        await Assert.ThrowsAnyAsync<Exception>(() => Bounded(outside!)),
                    };
                    Assert.All(
                        failures,
                        failure =>
                            Assert.Equal(
                                "Injected Closing failure.",
                                failure.GetBaseException().Message
                            )
                    );
                    Assert.Equal("ready", await host.AuthorityAsync());
                    // The failed destroy does not keep this turn from using the Actor.
                    Assert.Equal(
                        target,
                        Assert
                            .IsType<ZLinkActorCreateResult.Existing>(await host.GetOrCreateAsync())
                            .Actor
                    );
                }
            )
        );

        Assert.Empty(host.Failures);
        await Bounded(host.RequestActorAsync(DestroyHost.Target));
        Assert.Equal(1, host.Probe.Created - (turn == "callback" ? 1 : 0));
        host.Store.Closing = null;
        await Bounded(host.DestroyAsync("manager", target));
        await host.WaitForDestroyEndAsync();
        Assert.Equal("missing", await host.AuthorityAsync());
    }

    [Theory]
    [InlineData("handler")]
    [InlineData("own")]
    [InlineData("outside")]
    public async Task A_later_failure_is_reported_once_and_keeps_the_result(string turn)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        var delete = host.Store.Delete = new StoreStep(
            new InvalidOperationException("Injected delete failure.")
        );

        await Bounded(
            host.RunInTurnAsync(
                turn,
                async () =>
                {
                    await Bounded(host.DestroyAsync("context", target));
                    await Bounded(host.DestroyAsync("manager", target));
                }
            )
        );
        await Bounded(delete.Started.Task);
        await Bounded(host.DestroyAsync("manager", target));
        delete.Release.SetResult();

        await Assert.ThrowsAnyAsync<Exception>(() => host.WaitForDestroyEndAsync());
        await DestroyHost.UntilAsync(() => Task.FromResult(!host.Failures.IsEmpty));
        // The destroy already ended with a failure. A later call has the same accepted result.
        await Bounded(host.DestroyAsync("manager", target));
        await Bounded(host.DestroyAsync("context", target));
        Assert.Equal("closing", await host.AuthorityAsync());
        Assert.Equal(
            "Injected delete failure.",
            Assert.Single(host.Failures).GetBaseException().Message
        );
    }

    [Fact]
    public async Task Create_in_an_unknown_turn_waits_for_the_destroy()
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Task<ZLinkActorCreateResult>? next = null;

        await Bounded(
            host.RunInTurnAsync(
                "handler",
                async () =>
                {
                    await Bounded(host.DestroyAsync("context", target));
                    host.Store.LaterReads = null;
                    using (ExecutionContext.SuppressFlow())
                        next = Task.Run(() => host.GetOrCreateAsync());
                    await DestroyHost.UntilAsync(() =>
                        Task.FromResult(next.IsCompleted || host.Store.Reads >= 3)
                    );
                    Assert.False(next.IsCompleted);
                }
            )
        );

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await next!.WaitAsync(DestroyHost.Limit)
        );
        Assert.True(created.Actor.ObjectGeneration > target.ObjectGeneration);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Destroy_callers_share_the_accepted_result(bool deferredFailure)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);

        await Bounded(
            host.RunInTurnAsync(
                "own",
                async () =>
                {
                    var scope = ZLinkBoundSessionDispatchScope.Enter(target.ActorId);
                    var injected = new InvalidOperationException("Injected deferred failure.");
                    try
                    {
                        if (deferredFailure)
                            Assert.True(
                                ZLinkBoundSessionDispatchScope.TryDefer(
                                    target.ActorId,
                                    _ => ValueTask.FromException(injected)
                                )
                            );
                        else
                            while (
                                ZLinkBoundSessionDispatchScope.TrySubmitDeferred(
                                    target.ActorId,
                                    _ => ValueTask.CompletedTask
                                ) == ZLinkOneWaySubmitStatus.Submitted
                            ) { }

                        var owner = host.DestroyAsync("context", target);
                        var joined = host.DestroyAsync("context", target);
                        await Bounded(Task.WhenAll(owner, joined));
                    }
                    finally
                    {
                        if (deferredFailure)
                            Assert.Same(
                                injected,
                                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                                    scope.DisposeAsync().AsTask()
                                )
                            );
                        else
                            await scope.DisposeAsync();
                    }
                }
            )
        );
        await host.WaitForDestroyEndAsync();
        Assert.Equal("missing", await host.AuthorityAsync());
    }

    [Fact]
    public async Task Destroy_in_a_retiring_generation_preserves_Ready()
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        var closing = host.Store.Closing = new StoreStep();
        closing.Release.SetResult();
        Task? stop = null;

        await state.ExecuteDispatchAsync(
            async _ =>
            {
                stop = state.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask();
                Assert.False(stop.IsCompleted);
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    Bounded(host.DestroyAsync("context", target))
                );
                Assert.Equal(
                    $"Actor '{DestroyHost.Target}' belongs to a stopped framework runtime generation.",
                    failure.Message
                );
            },
            CancellationToken.None
        );

        await Bounded(stop!);
        Assert.False(closing.Started.Task.IsCompleted);
        Assert.Equal("ready", await host.AuthorityAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Destroy_acceptance_and_runtime_invalidation_are_ordered(bool stopFirst)
    {
        await using var host = await DestroyHost.StartAsync();
        await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));

        Task? invalidation = null;
        Task<Exception?>? closing = null;
        Task<Exception?>? terminal = null;
        var calls = 0;
        await state.ExecuteDispatchAsync(
            async _ =>
            {
                var operation = await state.ExecuteLockedAsync(
                    () =>
                        state.BeginOrJoinTeardownAttemptOnLane(
                            state.NativeActorRef!.Value,
                            publishClosing: true
                        ),
                    CancellationToken.None
                );
                closing = operation.Closing;
                terminal = operation.Completion;
                if (stopFirst)
                    invalidation = state.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask();

                var teardown = await state.ExecuteLockedAsync(
                    () =>
                        state.FinishClosingOnLane(
                            operation,
                            null,
                            async () =>
                            {
                                Interlocked.Increment(ref calls);
                                await state.ExecuteLockedAsync(
                                    () =>
                                    {
                                        state.CompleteTeardownAttemptOnLane(operation);
                                    },
                                    CancellationToken.None
                                );
                                return null;
                            }
                        ),
                    CancellationToken.None
                );
                invalidation ??= state.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask();
                Assert.False(invalidation.IsCompleted);
                Assert.True(closing!.IsCompleted);
                Assert.Equal(!stopFirst, teardown is not null);
            },
            CancellationToken.None
        );

        await Bounded(invalidation!);
        var failure = await closing!.WaitAsync(DestroyHost.Limit);
        Assert.Equal(stopFirst ? 0 : 1, Volatile.Read(ref calls));
        var result = await terminal!.WaitAsync(DestroyHost.Limit);
        if (stopFirst)
        {
            Assert.IsType<InvalidOperationException>(result);
            Assert.Same(result, failure);
        }
        else
        {
            Assert.Null(failure);
            Assert.Null(result);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Create_in_the_destroy_turn_uses_the_Closing_result(bool succeeds)
    {
        await using var host = await DestroyHost.StartAsync();
        var target = await host.CreateAsync(DestroyHost.Target);
        var existingActor = await Refused(host.CreateOnlyAsync());
        var writeFailure = new InvalidOperationException("Injected Closing failure.");
        var closing = host.Store.Closing = new StoreStep(succeeds ? null : writeFailure);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));

        await Bounded(
            host.RunInTurnAsync(
                "own",
                async () =>
                {
                    var destroy = host.DestroyAsync("context", target);
                    await Bounded(closing.Started.Task);
                    var getOrCreate = host.GetOrCreateAsync();
                    var create = host.CreateOnlyAsync();
                    await state.ExecuteLockedAsync(() => { }, CancellationToken.None);
                    closing.Release.TrySetResult();

                    if (succeeds)
                    {
                        await Bounded(destroy);
                        Assert.Equal(
                            ZLinkFrameworkErrorKind.InvalidOperation,
                            (await Refused(getOrCreate)).Kind
                        );
                        Assert.Equal(
                            ZLinkFrameworkErrorKind.AlreadyExists,
                            (await Refused(create)).Kind
                        );
                        return;
                    }

                    var failure = await Refused(destroy);
                    Assert.Same(writeFailure, failure.GetBaseException());
                    Assert.Equal(
                        target,
                        Assert
                            .IsType<ZLinkActorCreateResult.Existing>(
                                await getOrCreate.WaitAsync(DestroyHost.Limit)
                            )
                            .Actor
                    );
                    var existing = await Refused(create);
                    Assert.Equal(ZLinkFrameworkErrorKind.AlreadyExists, existing.Kind);
                    Assert.Equal(existingActor.Message, existing.Message);
                }
            )
        );
    }

    [Fact]
    public async Task A_completed_destroy_does_not_retain_additional_turns()
    {
        await using var host = await DestroyHost.StartAsync();
        await host.CreateAsync(DestroyHost.Target);
        Assert.True(host.Runtime.TryGetActorState(DestroyHost.Target, out var state));
        var lateTurn = await state.ExecuteLockedAsync(
            () =>
            {
                var nativeActor = state.NativeActorRef!.Value;
                var operation = state.BeginOrJoinTeardownAttemptOnLane(nativeActor);
                state.FailTeardownAttempt(
                    operation,
                    nativeDestroyed: false,
                    new InvalidOperationException("Injected teardown failure."),
                    keepTerminal: true
                );
                return JoinFromNewTurn(state, nativeActor);
            },
            CancellationToken.None
        );

        GC.Collect();
        Assert.False(lateTurn.IsAlive);
        GC.KeepAlive(state);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference JoinFromNewTurn(
        ZLinkActorRuntimeState state,
        ZLinkBackendActorRef nativeActor
    )
    {
        var turn = new object();
        state.BeginOrJoinTeardownAttemptOnLane(nativeActor, callerTurns: [turn]);
        return new WeakReference(turn);
    }

    private static TheoryData<string, string> Combine(params string[] places)
    {
        var data = new TheoryData<string, string>();
        foreach (var place in places)
        {
            data.Add(place, "context");
            data.Add(place, "manager");
        }
        return data;
    }

    private static async Task AssertRefusedAsync(DestroyHost host)
    {
        Assert.Equal(
            ZLinkFrameworkErrorKind.InvalidOperation,
            (await Refused(host.GetOrCreateAsync().WaitAsync(TimeSpan.FromSeconds(3)))).Kind
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.AlreadyExists,
            (await Refused(host.CreateOnlyAsync().WaitAsync(TimeSpan.FromSeconds(3)))).Kind
        );
    }

    private static async Task<ZLinkFrameworkException> Refused(Task call) =>
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => Bounded(call));

    private static async Task AssertTypeMismatchAsync(Task<ZLinkActorCreateResult> call) =>
        Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, (await Refused(call)).Kind);

    private static Task Bounded(Task task) => task.WaitAsync(DestroyHost.Limit);

    /// <summary>Runs work that does not belong to the caller's turn.</summary>
    private static Task Outside(Func<Task> work)
    {
        using (ExecutionContext.SuppressFlow())
            return Bounded(Task.Run(work));
    }
}
