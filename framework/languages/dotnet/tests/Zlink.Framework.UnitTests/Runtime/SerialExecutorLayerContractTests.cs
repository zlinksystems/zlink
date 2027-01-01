using System.Collections.Concurrent;
using System.Diagnostics;
using Zlink.Framework.Contracts.Spots;

namespace Zlink.Framework.UnitTests;

public sealed class SerialExecutorLayerContractTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task SubmissionPaths_SelectQueuesWithoutAnApplicationQueueArgument()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var spot = CreateSpotExecutor(errorSink, ZLinkUserSpotExecutionMode.PerActor);
        await using var session = new ZLinkSessionSerialExecutor(new object(), errorSink);
        var observed = new ConcurrentQueue<string>();

        await spot.ExecuteAsync(
            (_, _) =>
            {
                observed.Enqueue("spot");
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        await spot.ExecuteActorAsync(
            "actor-a",
            static (_, state, _) =>
            {
                state.Enqueue("actor");
                return ValueTask.CompletedTask;
            },
            observed,
            CancellationToken.None
        );
        await spot.ExecuteTimerAsync(
            "tick",
            static (_, state, _) =>
            {
                state.Enqueue("timer");
                return ValueTask.CompletedTask;
            },
            observed,
            CancellationToken.None
        );
        await spot.ExecuteLifecycleAsync(
            (_, _) =>
            {
                observed.Enqueue("lifecycle");
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        var sessionRan = NewSignal();
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            session.ExecuteApplication(_ =>
            {
                observed.Enqueue("session");
                sessionRan.TrySetResult();
                return ValueTask.CompletedTask;
            })
        );
        await sessionRan.Task.WaitAsync(TestTimeout);

        Assert.Equal(
            new[] { "spot", "actor", "timer", "lifecycle", "session" },
            observed.ToArray()
        );
    }

    [Fact]
    public async Task PerActor_TwoActorHandlersOverlap()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor
        );
        var release = NewSignal();
        var bothStarted = NewSignal();
        var startedCount = 0;

        async ValueTask BlockAsync()
        {
            if (Interlocked.Increment(ref startedCount) == 2)
                bothStarted.TrySetResult();
            await release.Task.ConfigureAwait(false);
        }

        var first = ExecuteActorAsync(executor, "actor-a", BlockAsync);
        var second = ExecuteActorAsync(executor, "actor-b", BlockAsync);

        await bothStarted.Task.WaitAsync(TestTimeout);
        Assert.Equal(2, Volatile.Read(ref startedCount));

        release.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TestTimeout);
    }

    [Fact]
    public async Task SpotWide_StartsNextActorOnlyAfterThePreviousActorFinishes()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.SpotWide
        );
        var firstStarted = NewSignal();
        var releaseFirst = NewSignal();
        var secondStarted = NewSignal();
        var order = new ConcurrentQueue<string>();

        var first = ExecuteActorAsync(
            executor,
            "actor-a",
            async () =>
            {
                order.Enqueue("first:start");
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
                order.Enqueue("first:end");
            }
        );
        await firstStarted.Task.WaitAsync(TestTimeout);

        var second = ExecuteActorAsync(
            executor,
            "actor-b",
            () =>
            {
                order.Enqueue("second:start");
                secondStarted.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );

        Assert.NotSame(secondStarted.Task, await Task.WhenAny(secondStarted.Task, Task.Delay(100)));

        releaseFirst.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TestTimeout);
        Assert.Equal(new[] { "first:start", "first:end", "second:start" }, order.ToArray());
    }

    [Fact]
    public async Task SameActor_RetainsSubmissionOrderInBothExecutionModes()
    {
        foreach (
            var mode in new[]
            {
                ZLinkUserSpotExecutionMode.PerActor,
                ZLinkUserSpotExecutionMode.SpotWide,
            }
        )
        {
            using var errorSink = new ZLinkRuntimeErrorSink();
            await using var executor = CreateSpotExecutor(errorSink, mode);
            var firstStarted = NewSignal();
            var releaseFirst = NewSignal();
            var secondStarted = NewSignal();
            var order = new ConcurrentQueue<string>();

            var first = ExecuteActorAsync(
                executor,
                "actor-a",
                async () =>
                {
                    order.Enqueue("first:start");
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                    order.Enqueue("first:end");
                }
            );
            await firstStarted.Task.WaitAsync(TestTimeout);
            var second = ExecuteActorAsync(
                executor,
                "actor-a",
                () =>
                {
                    order.Enqueue("second");
                    secondStarted.TrySetResult();
                    return ValueTask.CompletedTask;
                }
            );

            Assert.NotSame(
                secondStarted.Task,
                await Task.WhenAny(secondStarted.Task, Task.Delay(100))
            );
            releaseFirst.TrySetResult();
            await Task.WhenAll(first, second).WaitAsync(TestTimeout);
            Assert.Equal(new[] { "first:start", "first:end", "second" }, order.ToArray());
        }
    }

    [Fact]
    public async Task PerActor_TimerNamesOverlapWhileOneNameRetainsFifo()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor
        );
        var tickStarted = NewSignal();
        var releaseTick = NewSignal();
        var tickSecondStarted = NewSignal();
        var beatStarted = NewSignal();
        var order = new ConcurrentQueue<string>();

        var tickFirst = ExecuteTimerAsync(
            executor,
            "tick",
            async () =>
            {
                order.Enqueue("tick:first:start");
                tickStarted.TrySetResult();
                await releaseTick.Task.ConfigureAwait(false);
                order.Enqueue("tick:first:end");
            }
        );
        await tickStarted.Task.WaitAsync(TestTimeout);
        var tickSecond = ExecuteTimerAsync(
            executor,
            "tick",
            () =>
            {
                order.Enqueue("tick:second");
                tickSecondStarted.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var beat = ExecuteTimerAsync(
            executor,
            "beat",
            () =>
            {
                order.Enqueue("beat");
                beatStarted.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );

        await beatStarted.Task.WaitAsync(TestTimeout);
        Assert.False(tickSecondStarted.Task.IsCompleted);
        releaseTick.TrySetResult();
        await Task.WhenAll(tickFirst, tickSecond, beat).WaitAsync(TestTimeout);
        Assert.Equal(
            new[] { "tick:first:start", "beat", "tick:first:end", "tick:second" },
            order.ToArray()
        );
    }

    [Theory]
    [InlineData("root")]
    [InlineData("actor")]
    [InlineData("timer")]
    public async Task HostShutdown_closes_after_accepted_lane_tail(string laneName)
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        var firstStarted = NewSignal();
        var releaseFirst = NewSignal();
        var secondStarted = NewSignal();
        var closing = NewSignal();
        var order = new ConcurrentQueue<string>();
        Task shutdown;
        Task first;
        Task second;
        var shutdownStarted = new TaskCompletionSource<Task>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var applicationSelections = 0;
        ZLinkSpotSerialExecutor executor = null!;
        executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor,
            spotLanePolicy: CreatePolicy(ownerTimeBudget: TimeSpan.FromTicks(1)),
            executionGateObserved: operation =>
            {
                if (
                    laneName == "root"
                    && operation == ZLinkSerialGateOperation.ConsumerAdmissionLock
                )
                {
                    var selection = Interlocked.Increment(ref applicationSelections);
                    if (selection == 2)
                        shutdownStarted.TrySetResult(
                            executor
                                .ExecuteQuiescentLifecycleAsync(
                                    (_, _) =>
                                    {
                                        order.Enqueue("closing");
                                        closing.TrySetResult();
                                        return ValueTask.FromResult(true);
                                    },
                                    CancellationToken.None,
                                    ZLinkSpotCloseReason.HostShutdown
                                )
                                .AsTask()
                        );
                }
            }
        );
        await using var executorLifetime = executor;

        Task Run(Func<ValueTask> callback) =>
            laneName switch
            {
                "root" => executor
                    .ExecuteAsync(
                        async (_, _) => await callback().ConfigureAwait(false),
                        CancellationToken.None
                    )
                    .AsTask(),
                "actor" => ExecuteActorAsync(executor, "lane-actor", callback),
                "timer" => ExecuteTimerAsync(executor, "lane-timer", callback),
                _ => throw new InvalidOperationException($"Unknown lane {laneName}."),
            };

        if (laneName == "root")
        {
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                executor.QueueAccepted(
                    ReadOnlyMemory<byte>.Empty,
                    async (_, _) =>
                    {
                        order.Enqueue("first-start");
                        firstStarted.TrySetResult();
                        await releaseFirst.Task.ConfigureAwait(false);
                        order.Enqueue("first-end");
                    },
                    static () => { },
                    out first
                )
            );
            await firstStarted.Task.WaitAsync(TestTimeout);
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                executor.QueueAccepted(
                    ReadOnlyMemory<byte>.Empty,
                    (_, _) =>
                    {
                        order.Enqueue("second");
                        secondStarted.TrySetResult();
                        return ValueTask.CompletedTask;
                    },
                    static () => { },
                    out second
                )
            );
            Assert.Equal(2, executor.PendingApplicationCount);
            releaseFirst.TrySetResult();
            shutdown = await shutdownStarted.Task.WaitAsync(TestTimeout);
        }
        else
        {
            first = Run(async () =>
            {
                order.Enqueue("first-start");
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
                order.Enqueue("first-end");
            });
            await firstStarted.Task.WaitAsync(TestTimeout);
            second = Run(() =>
            {
                order.Enqueue("second");
                secondStarted.TrySetResult();
                return ValueTask.CompletedTask;
            });
            Assert.False(second.IsCompleted);
            Assert.Equal(2, executor.PendingApplicationCount);

            shutdown = executor
                .ExecuteQuiescentLifecycleAsync(
                    (_, _) =>
                    {
                        order.Enqueue("closing");
                        closing.TrySetResult();
                        return ValueTask.FromResult(true);
                    },
                    CancellationToken.None,
                    ZLinkSpotCloseReason.HostShutdown
                )
                .AsTask();
            Assert.True(executor.HasClosingSeal);
            Assert.False(closing.Task.IsCompleted);
            releaseFirst.TrySetResult();
        }

        await secondStarted.Task.WaitAsync(TestTimeout);
        await Task.WhenAll(first, second, shutdown).WaitAsync(TestTimeout);
        Assert.Equal(new[] { "first-start", "first-end", "second", "closing" }, order.ToArray());
    }

    [Fact]
    public async Task HostShutdown_deadline_bounds_an_unfinished_accepted_handler()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor
        );
        var handlerStarted = NewSignal();
        var neverRelease = NewSignal();
        var closing = NewSignal();
        Assert.Equal(
            ZLinkAcceptedWorkAdmission.Accepted,
            executor.QueueAccepted(
                ReadOnlyMemory<byte>.Empty,
                async (_, _) =>
                {
                    handlerStarted.TrySetResult();
                    await neverRelease.Task.ConfigureAwait(false);
                },
                static () => { },
                out var completion
            )
        );
        await handlerStarted.Task.WaitAsync(TestTimeout);

        using var deadline = new CancellationTokenSource();
        var shutdown = executor
            .ExecuteQuiescentLifecycleAsync(
                (_, _) =>
                {
                    closing.TrySetResult();
                    return ValueTask.FromResult(true);
                },
                deadline.Token,
                ZLinkSpotCloseReason.HostShutdown
            )
            .AsTask();
        Assert.False(closing.Task.IsCompleted);
        deadline.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => shutdown);
        Assert.False(completion.IsCompleted);
        neverRelease.TrySetResult();
        await completion.WaitAsync(TestTimeout);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostShutdown_releases_unrestored_relocation_reservations(
        bool unknownAfterShutdownStarts
    )
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        var consumerAtAdmission = NewSignal();
        var releaseConsumer = NewSignal();
        var applicationDrainWaitStarted = NewSignal();
        var shutdownBarrierStarted = NewSignal();
        var consumerSelections = 0;
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor,
            executionGateObserved: operation =>
            {
                if (operation == ZLinkSerialGateOperation.HostShutdownApplicationDrainWait)
                    applicationDrainWaitStarted.TrySetResult();
                if (operation == ZLinkSerialGateOperation.HostShutdownBarrierStarted)
                    shutdownBarrierStarted.TrySetResult();
                if (
                    operation == ZLinkSerialGateOperation.ConsumerAdmissionLock
                    && Interlocked.Increment(ref consumerSelections) == 1
                )
                {
                    consumerAtAdmission.TrySetResult();
                    releaseConsumer.Task.GetAwaiter().GetResult();
                }
            }
        );
        var capturedStarted = NewSignal();
        Assert.Equal(
            ZLinkAcceptedWorkAdmission.Accepted,
            executor.QueueAccepted(
                ReadOnlyMemory<byte>.Empty,
                (_, _) =>
                {
                    capturedStarted.TrySetResult();
                    return ValueTask.CompletedTask;
                },
                static () => { },
                out _
            )
        );
        await consumerAtAdmission.Task.WaitAsync(TestTimeout);
        var sealTask = executor.TrySealRelocationAsync().AsTask();
        releaseConsumer.TrySetResult();
        var seal = Assert.IsType<ZLinkSpotExecutionRelocationSeal>(
            await sealTask.WaitAsync(TestTimeout)
        );
        Assert.Single(seal.QueueSeal.Captured);
        var heldStarted = NewSignal();
        Assert.Equal(
            ZLinkAcceptedWorkAdmission.Accepted,
            executor.QueueAccepted(
                ReadOnlyMemory<byte>.Empty,
                (_, _) =>
                {
                    heldStarted.TrySetResult();
                    return ValueTask.CompletedTask;
                },
                static () => { },
                out _
            )
        );

        if (!unknownAfterShutdownStarts)
            executor.MarkRelocationTerminalWithUnrestoredWork(seal);
        var closing = NewSignal();
        var shutdown = executor
            .ExecuteQuiescentLifecycleAsync(
                (_, _) =>
                {
                    closing.TrySetResult();
                    return ValueTask.FromResult(true);
                },
                CancellationToken.None,
                ZLinkSpotCloseReason.HostShutdown
            )
            .AsTask();
        await shutdownBarrierStarted.Task.WaitAsync(TestTimeout);
        if (unknownAfterShutdownStarts)
            await applicationDrainWaitStarted.Task.WaitAsync(TestTimeout);
        Assert.Equal(
            ZLinkAcceptedWorkAdmission.Closed,
            executor.QueueAccepted(
                ReadOnlyMemory<byte>.Empty,
                static (_, _) => ValueTask.CompletedTask,
                static () => { },
                out _
            )
        );
        if (unknownAfterShutdownStarts)
        {
            Assert.False(closing.Task.IsCompleted);
            executor.MarkRelocationTerminalWithUnrestoredWork(seal);
        }

        await shutdown.WaitAsync(TestTimeout);
        Assert.True(closing.Task.IsCompletedSuccessfully);
        Assert.False(capturedStarted.Task.IsCompleted);
        Assert.False(heldStarted.Task.IsCompleted);
    }

    [Fact]
    public async Task ActorMailboxQueuesSameActorWorkInBothModes()
    {
        foreach (
            var mode in new[]
            {
                ZLinkUserSpotExecutionMode.PerActor,
                ZLinkUserSpotExecutionMode.SpotWide,
            }
        )
        {
            using var errorSink = new ZLinkRuntimeErrorSink();
            await using var executor = CreateSpotExecutor(
                errorSink,
                mode,
                actorLanePolicy: CreatePolicy()
            );
            var firstStarted = NewSignal();
            var releaseFirst = NewSignal();

            var first = ExecuteActorAsync(
                executor,
                "actor-a",
                async () =>
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.ConfigureAwait(false);
                }
            );
            await firstStarted.Task.WaitAsync(TestTimeout);

            var queued = ExecuteActorAsync(
                executor,
                "actor-a",
                static () => ValueTask.CompletedTask
            );

            var otherActor = ExecuteActorAsync(
                executor,
                "actor-b",
                static () => ValueTask.CompletedTask
            );
            releaseFirst.TrySetResult();
            await Task.WhenAll(first, queued, otherActor).WaitAsync(TestTimeout);
        }
    }

    [Fact]
    public async Task SpotWide_ActorMailboxQueuesTwoFollowUpTurnsWhileTheFirstRuns()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.SpotWide,
            actorLanePolicy: CreatePolicy()
        );
        var firstStarted = NewSignal();
        var releaseFirst = NewSignal();

        var first = ExecuteActorAsync(
            executor,
            "actor-a",
            async () =>
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            }
        );
        await firstStarted.Task.WaitAsync(TestTimeout);

        var large = ExecuteActorAsync(executor, "actor-a", static () => ValueTask.CompletedTask);
        var small = ExecuteActorAsync(executor, "actor-a", static () => ValueTask.CompletedTask);

        releaseFirst.TrySetResult();
        await Task.WhenAll(first, large, small).WaitAsync(TestTimeout);
    }

    [Fact]
    public async Task SpotWide_UpperQueueAcceptsAnotherActorWhileTheFirstRuns()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.SpotWide,
            spotLanePolicy: CreatePolicy(),
            actorLanePolicy: CreatePolicy()
        );
        var firstStarted = NewSignal();
        var releaseFirst = NewSignal();

        var first = ExecuteActorAsync(
            executor,
            "actor-a",
            async () =>
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            }
        );
        await firstStarted.Task.WaitAsync(TestTimeout);

        var second = ExecuteActorAsync(executor, "actor-b", static () => ValueTask.CompletedTask);

        releaseFirst.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TestTimeout);
    }

    [Fact]
    public async Task LifecycleWorkOvertakesApplicationOnlyToLifecycleBurstLimit()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.SpotWide,
            spotLanePolicy: CreatePolicy(lifecycleBurstLimit: 2)
        );
        var blockerStarted = NewSignal();
        var releaseBlocker = NewSignal();
        var order = new ConcurrentQueue<string>();

        var blocker = executor
            .ExecuteAsync(
                async (_, _) =>
                {
                    blockerStarted.TrySetResult();
                    await releaseBlocker.Task.ConfigureAwait(false);
                },
                CancellationToken.None
            )
            .AsTask();
        await blockerStarted.Task.WaitAsync(TestTimeout);

        var application = executor
            .ExecuteAsync(
                (_, _) =>
                {
                    order.Enqueue("application");
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            )
            .AsTask();
        var lifecycle = Enumerable
            .Range(1, 3)
            .Select(index =>
                executor
                    .ExecuteLifecycleAsync(
                        (_, _) =>
                        {
                            order.Enqueue($"lifecycle-{index}");
                            return ValueTask.CompletedTask;
                        },
                        CancellationToken.None
                    )
                    .AsTask()
            )
            .ToArray();

        releaseBlocker.TrySetResult();
        await Task.WhenAll(lifecycle.Append(application).Append(blocker)).WaitAsync(TestTimeout);
        Assert.Equal(
            new[] { "lifecycle-1", "lifecycle-2", "application", "lifecycle-3" },
            order.ToArray()
        );
    }

    [Fact]
    public async Task OwnerTimeBudget_YieldsAnOverloadedActorBeforeItsRemainingRecordsRun()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        using var releaseFirst = new ManualResetEventSlim();
        var budget = TimeSpan.FromTicks(1);
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.PerActor,
            actorLanePolicy: CreatePolicy(ownerTimeBudget: budget)
        );

        // Keep B ready on the same worker that must yield A after its first record.
        var blockerCount = ZLinkProcessExecutionPool.ApplicationWorkerCount - 1;
        using var blockersStarted = new CountdownEvent(blockerCount);
        using var releaseBlockers = new ManualResetEventSlim();
        var failures = new ConcurrentQueue<Exception>();
        await using var blockers = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                blockersStarted.Signal();
                Assert.True(releaseBlockers.Wait(TestTimeout));
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: blockerCount
        );
        var firstStarted = NewSignal();
        var events = new ConcurrentQueue<string>();
        try
        {
            blockers.Signal(blockerCount);
            Assert.True(blockersStarted.Wait(TestTimeout));
            var first = ExecuteActorAsync(
                executor,
                "actor-a",
                () =>
                {
                    var startedAt = Stopwatch.GetTimestamp();
                    events.Enqueue("A0");
                    firstStarted.TrySetResult();
                    Assert.True(releaseFirst.Wait(TestTimeout));
                    while (Stopwatch.GetElapsedTime(startedAt) < budget) { }
                    return ValueTask.CompletedTask;
                }
            );
            await firstStarted.Task.WaitAsync(TestTimeout);

            var remaining = ExecuteActorAsync(
                executor,
                "actor-a",
                () =>
                {
                    events.Enqueue("A1");
                    return ValueTask.CompletedTask;
                }
            );
            var otherActor = ExecuteActorAsync(
                executor,
                "actor-b",
                () =>
                {
                    events.Enqueue("B");
                    return ValueTask.CompletedTask;
                }
            );
            releaseFirst.Set();

            await Task.WhenAll(first, remaining, otherActor).WaitAsync(TestTimeout);
            Assert.Equal(new[] { "A0", "B", "A1" }, events.ToArray());
        }
        finally
        {
            releaseFirst.Set();
            releaseBlockers.Set();
        }
        await blockers.DisposeAsync();
        Assert.Empty(failures);
    }

    [Fact]
    public async Task SameGateAwaitedRequest_ThrowsImmediatelyAtThePublicCallSite()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateSpotExecutor(
            errorSink,
            ZLinkUserSpotExecutionMode.SpotWide
        );

        await executor.ExecuteAsync(
            async (_, _) =>
            {
                var call = new ZLinkInstanceSpotRequestCall<object>(
                    null!,
                    "test-spot",
                    new object()
                );

                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await call.Async<object>()
                );

                Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
            },
            CancellationToken.None
        );
    }

    private static ZLinkSpotSerialExecutor CreateSpotExecutor(
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkUserSpotExecutionMode mode,
        ZLinkExecutionLanePolicy? spotLanePolicy = null,
        ZLinkExecutionLanePolicy? actorLanePolicy = null,
        ZLinkExecutionLanePolicy? timerLanePolicy = null,
        Action<ZLinkSerialGateOperation>? executionGateObserved = null
    )
    {
        return new ZLinkSpotSerialExecutor(
            null!,
            static () => false,
            CancellationToken.None,
            errorSink,
            executionMode: mode,
            spotLanePolicy: spotLanePolicy,
            actorLanePolicy: actorLanePolicy,
            timerLanePolicy: timerLanePolicy,
            executionGateObserved: executionGateObserved
        );
    }

    private static ZLinkExecutionLanePolicy CreatePolicy(
        int lifecycleBurstLimit = 8,
        TimeSpan? ownerTimeBudget = null
    )
    {
        return new ZLinkExecutionLanePolicy(
            lifecycleBurstLimit,
            ownerTimeBudget ?? TimeSpan.FromSeconds(1)
        );
    }

    private static Task ExecuteActorAsync(
        ZLinkSpotSerialExecutor executor,
        string actorId,
        Func<ValueTask> operation
    )
    {
        return executor
            .ExecuteActorAsync(
                actorId,
                static (_, callback, _) => callback(),
                operation,
                CancellationToken.None
            )
            .AsTask();
    }

    private static Task ExecuteTimerAsync(
        ZLinkSpotSerialExecutor executor,
        string timerName,
        Func<ValueTask> operation
    )
    {
        return executor
            .ExecuteTimerAsync(
                timerName,
                static (_, callback, _) => callback(),
                operation,
                CancellationToken.None
            )
            .AsTask();
    }

    private static TaskCompletionSource NewSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
