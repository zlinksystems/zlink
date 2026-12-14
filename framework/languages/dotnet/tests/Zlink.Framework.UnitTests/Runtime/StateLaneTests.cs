using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Specifies <see cref="ZLinkStateLane"/>, the ownership primitive every converted state component
/// relies on. Each test states one guarantee a component author is allowed to assume.
/// </summary>
public sealed class StateLaneTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SynchronousTurn_PreservesOwnershipAcrossInlineTurns(bool suppressFlow)
    {
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();
        var suppression = suppressFlow ? ExecutionContext.SuppressFlow() : default;
        try
        {
            Assert.True(
                outer.TryRunSynchronously(
                    unused =>
                    {
                        Assert.Same(outer, ZLinkStateLane.Current);
                        Assert.True(outer.IsOnLane);
                        Assert.Throws<InvalidOperationException>(() =>
                            outer.TryRunSynchronously(static _ => true, 0, out _)
                        );

                        var inline = inner.RunAsync(() =>
                        {
                            Assert.Same(inner, ZLinkStateLane.Current);
                            Assert.True(inner.IsOnLane);
                            Assert.True(outer.IsOnLane);
                            Assert.Throws<InvalidOperationException>(outer.ThrowIfReentrant);
                            return true;
                        });
                        Assert.True(inline.IsCompleted);
                        Assert.True(inline.GetAwaiter().GetResult());
                        Assert.Same(outer, ZLinkStateLane.Current);
                        return true;
                    },
                    0,
                    out _
                )
            );
            Assert.Null(ZLinkStateLane.Current);
            Assert.False(outer.IsOnLane);
            Assert.False(inner.IsOnLane);
            Assert.Equal(suppressFlow, ExecutionContext.IsFlowSuppressed());
        }
        finally
        {
            if (suppressFlow)
                suppression.Undo();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SynchronousTurn_RestoresNestedOwnershipAfterFailure(bool suppressFlow)
    {
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();
        var failure = new InvalidOperationException("turn failed");
        var suppression = suppressFlow ? ExecutionContext.SuppressFlow() : default;
        try
        {
            var thrown = Assert.Throws<InvalidOperationException>(() =>
                outer.TryRunSynchronously<int, bool>(
                    unused =>
                    {
                        var nested = Assert.Throws<InvalidOperationException>(() =>
                            inner.TryRunSynchronously<int, bool>(
                                _ =>
                                {
                                    Assert.Same(inner, ZLinkStateLane.Current);
                                    Assert.True(inner.IsOnLane);
                                    Assert.True(outer.IsOnLane);
                                    throw failure;
                                },
                                0,
                                out _
                            )
                        );
                        Assert.Same(failure, nested);
                        Assert.Same(outer, ZLinkStateLane.Current);
                        Assert.True(outer.IsOnLane);
                        Assert.False(inner.IsOnLane);
                        throw failure;
                    },
                    0,
                    out _
                )
            );
            Assert.Same(failure, thrown);
            Assert.Null(ZLinkStateLane.Current);
            Assert.False(outer.IsOnLane);
            Assert.False(inner.IsOnLane);
            Assert.True(
                outer.TryRunSynchronously(static lane => lane.IsOnLane, outer, out var owns)
            );
            Assert.True(owns);
        }
        finally
        {
            if (suppressFlow)
                suppression.Undo();
        }
        Assert.True(await inner.RunAsync(static lane => lane.IsOnLane, inner));
        Assert.True(await outer.RunAsync(static lane => lane.IsOnLane, outer));
        Assert.Null(ZLinkStateLane.Current);
    }

    [Fact]
    public async Task SynchronousTurn_DoesNotFlowOwnershipIntoCancellationCallback()
    {
        await using var lane = new ZLinkStateLane();
        using var source = new CancellationTokenSource();
        var callerThread = Environment.CurrentManagedThreadId;
        (int Thread, bool IsOnLane, ZLinkStateLane? Current) observed = default;
        Assert.True(
            lane.TryRunSynchronously(
                _ =>
                    source.Token.Register(() =>
                        observed = (
                            Environment.CurrentManagedThreadId,
                            lane.IsOnLane,
                            ZLinkStateLane.Current
                        )
                    ),
                0,
                out var registration
            )
        );

        using (registration)
            await Task.Factory.StartNew(
                () => source.Cancel(),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            );
        Assert.NotEqual(0, observed.Thread);
        Assert.NotEqual(callerThread, observed.Thread);
        Assert.False(observed.IsOnLane);
        Assert.Null(observed.Current);
    }

#if DEBUG
    [Fact]
    public async Task SynchronousTurn_RejectsBlockingInfrastructureWait()
    {
        await using var lane = new ZLinkStateLane();
        Assert.True(
            lane.TryRunSynchronously(
                static _ =>
                {
                    Assert.Throws<InvalidOperationException>(() =>
                        ZLinkInfrastructureWaitGuard.ThrowIfBlocking(false, "test completion")
                    );
                    ZLinkInfrastructureWaitGuard.ThrowIfBlocking(true, "test completion");
                    return true;
                },
                0,
                out _
            )
        );
    }
#endif

    [Fact]
    public async Task TryRunSynchronously_UsesIdleLaneAndRefusesAnEarlierSuspendedTurn()
    {
        await using var lane = new ZLinkStateLane();
        var callerThread = Environment.CurrentManagedThreadId;
        Assert.True(
            lane.TryRunSynchronously(
                static state => Environment.CurrentManagedThreadId == state,
                callerThread,
                out var ranOnCaller
            )
        );
        Assert.True(ranOnCaller);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var predecessor = lane.RunAsync(
            (Func<ValueTask>)(
                async () =>
                {
                    entered.TrySetResult();
                    await finish.Task;
                }
            )
        );
        await entered.Task;
        Assert.False(lane.TryRunSynchronously(static _ => 1, 0, out _));

        var follower = lane.RunAsync(static () => 2);
        Assert.False(follower.IsCompleted);
        finish.TrySetResult();
        await predecessor;
        Assert.Equal(2, await follower);
        Assert.True(lane.TryRunSynchronously(static _ => 3, 0, out var afterDrain));
        Assert.Equal(3, afterDrain);
    }

    [Fact]
    public async Task InlineAndQueuedCancellationExceptions_KeepTheSameFaultedResult()
    {
        await using var lane = new ZLinkStateLane();
        using var cancellation = new CancellationTokenSource();
        var failure = new OperationCanceledException(cancellation.Token);
        var inline = lane.RunAsync<int>(() => throw failure);
        Assert.True(inline.IsFaulted);
        Assert.Same(
            failure,
            await Assert.ThrowsAsync<OperationCanceledException>(async () => await inline)
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = lane.RunAsync(async () =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task;
        var queued = lane.RunAsync<int>(() => throw failure);
        release.SetResult();
        await held;
        Assert.Same(
            failure,
            await Assert.ThrowsAsync<OperationCanceledException>(async () => await queued)
        );
        Assert.True(queued.IsFaulted);
    }

    [Fact]
    public async Task MixedQueuedPostsAndResults_PreserveFifoAndSelfPostDeferral()
    {
        await using var lane = new ZLinkStateLane();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>();
        var first = lane.RunAsync(async () =>
        {
            order.Add(0);
            entered.SetResult();
            await release.Task;
            order.Add(1);
        });
        await entered.Task;
        Assert.True(
            lane.TryPost(() =>
            {
                Assert.Same(lane, ZLinkStateLane.Current);
                order.Add(2);
                Assert.True(lane.TryPost(() => order.Add(5)));
                Assert.Throws<InvalidOperationException>(() => lane.RunAsync(static () => 0));
            })
        );
        var result = lane.RunAsync(() =>
        {
            order.Add(3);
            return 42;
        });
        Assert.True(lane.TryPost(() => order.Add(4)));
        Assert.Equal(new[] { 0 }, order);
        release.SetResult();
        await first;
        Assert.Equal(42, await result);
        await lane.DisposeAsync();
        Assert.Equal(Enumerable.Range(0, 6), order);
        Assert.False(lane.TryPost(static () => { }));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task IdlePost_RestoresContextAndContinuesAfterFailure(bool suppressed, bool fail)
    {
        await using var lane = new ZLinkStateLane();
        var ambient = new AsyncLocal<object?> { Value = new object() };
        var value = ambient.Value;
        var suppression = suppressed ? ExecutionContext.SuppressFlow() : default;
        try
        {
            var context = ExecutionContext.Capture();
            ZLinkStateLane? observedLane = null;
            object? observedAmbient = null;
            Assert.True(
                lane.TryPost(() =>
                {
                    observedLane = ZLinkStateLane.Current;
                    observedAmbient = ambient.Value;
                    ambient.Value = new object();
                    if (fail)
                        throw new InvalidOperationException("posted failure");
                })
            );
            Assert.Same(lane, observedLane);
            Assert.Same(value, observedAmbient);
            Assert.Same(value, ambient.Value);
            Assert.Same(context, ExecutionContext.Capture());
            Assert.Equal(suppressed, ExecutionContext.IsFlowSuppressed());
            Assert.Null(ZLinkStateLane.Current);
        }
        finally
        {
            if (suppressed)
                suppression.Undo();
        }
        Assert.Equal(42, await lane.RunAsync(static () => 42));
    }

    [Fact]
    public async Task IdlePost_UsesTheSameTurnStorageAsAnInlineResult()
    {
        await using var lane = new ZLinkStateLane();
        var value = 0;
        Action<int> post = next => value = next;
        Func<int, int> result = next => value = next;
        for (var index = 0; index < 256; index++)
        {
            lane.TryPost(post, index);
            _ = lane.RunAsync(result, index).GetAwaiter().GetResult();
        }
        var measured = PerCallAllocation.MinWindowPair(
            next => lane.TryPost(post, next),
            next => lane.RunAsync(result, next).GetAwaiter().GetResult(),
            1024
        );
        Assert.Equal(1023, value);
        output.WriteLine(
            $"posted={measured.First / 1024.0} B/turn, result={measured.Second / 1024.0} B/turn"
        );
        Assert.True(
            measured.First <= measured.Second,
            $"posted={measured.First / 1024.0} B/turn, result={measured.Second / 1024.0} B/turn"
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SynchronousPost_RestoresContextAndDefersItsOwnFollowup(bool suppress)
    {
        await using var lane = new ZLinkStateLane();
        var ambient = new AsyncLocal<int> { Value = 7 };
        var order = new List<int>();
        if (suppress)
        {
            using (ExecutionContext.SuppressFlow())
                Post();
        }
        else
            Post();
        Assert.Equal(new[] { 1, 2, 3 }, order);
        Assert.Equal(7, ambient.Value);
        Assert.Null(ZLinkStateLane.Current);
        Assert.False(ExecutionContext.IsFlowSuppressed());

        void Post()
        {
            var context = ExecutionContext.Capture();
            Assert.True(
                lane.TryPost(() =>
                {
                    Assert.True(lane.IsOnLane);
                    Assert.Throws<InvalidOperationException>(() => lane.RunAsync(static () => 0));
                    ambient.Value = 9;
                    order.Add(1);
                    Assert.True(
                        lane.TryPost(() =>
                        {
                            Assert.True(lane.IsOnLane);
                            Assert.Equal(9, ambient.Value);
                            order.Add(3);
                        })
                    );
                    order.Add(2);
                })
            );
            Assert.Equal(suppress, ExecutionContext.IsFlowSuppressed());
            Assert.Same(context, ExecutionContext.Capture());
        }
    }

    [Fact]
    public async Task AcceptedPost_RunsEvenWhenCloseRacesItsInlineTurn()
    {
        // TryPost true hands the caller's release work to the lane, so an accepted
        // post must run even when DisposeAsync lands between entry and the turn.
        const int attempts = 20_000;
        var lost = 0;
        var accepted = 0;
        using var start = new Barrier(2);
        for (var attempt = 0; attempt < attempts; attempt++)
        {
            var lane = new ZLinkStateLane();
            var ran = 0;
            var post = Task.Run(() =>
            {
                start.SignalAndWait();
                return lane.TryPost(() => Interlocked.Exchange(ref ran, 1));
            });
            var close = Task.Run(async () =>
            {
                start.SignalAndWait();
                await lane.DisposeAsync();
            });
            var posted = await post.WaitAsync(TimeSpan.FromSeconds(5));
            await close.WaitAsync(TimeSpan.FromSeconds(5));
            if (!posted)
                continue;
            accepted++;
            if (Volatile.Read(ref ran) == 0)
                lost++;
        }
        Assert.True(accepted > 0, "no post was accepted; the race was not exercised");
        Assert.Equal(0, lost);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SynchronousCancellationException_RemainsFaultedInlineAndQueued(bool queued)
    {
        await using var lane = new ZLinkStateLane();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (queued)
        {
            _ = lane.RunAsync(async () =>
            {
                entered.SetResult();
                await release.Task;
            });
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        var failure = new OperationCanceledException("synchronous lane failure");
        var operation = lane.RunAsync<int>(() => throw failure);
        release.TrySetResult();
        var task = operation.AsTask();
        Assert.Same(
            failure,
            await Assert.ThrowsAsync<OperationCanceledException>(async () => await task)
        );
        Assert.True(task.IsFaulted);
        Assert.False(task.IsCanceled);
        Assert.Equal(42, await lane.RunAsync(static () => 42));
        Assert.Null(ZLinkStateLane.Current);
    }

    [Fact]
    public async Task AsynchronousPost_PreservesFailureAndContinuesLaterTurns()
    {
        await using var lane = new ZLinkStateLane();
        var failure = new InvalidOperationException("lane callback failed");
        var operation = lane.RunAsync(() => ValueTask.FromException(failure));
        var following = lane.RunAsync(() => 42);
        Assert.Same(
            failure,
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await operation)
        );
        Assert.Equal(42, await following);
    }

    [Fact]
    public async Task IdleSynchronousTurn_ReturnsValueWithoutATask()
    {
        await using var lane = new ZLinkStateLane();
        var result = lane.RunAsync(static () => 48);
        Assert.Equal(ValueTask.FromResult(48), result);
        Assert.Equal(48, await result);

        var completed = lane.RunAsync(static () => { });
        Assert.Equal(ValueTask.CompletedTask, completed);
        await completed;
    }

    [Fact]
    public async Task NestedIdleTurn_RestoresOuterOwnershipEvenWhenInnerWorkFails()
    {
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();
        await outer.RunAsync(() =>
        {
            Assert.True(outer.IsOnLane);
            Assert.Throws<InvalidOperationException>(() =>
                inner
                    .RunAsync<int>(() => throw new InvalidOperationException("inner"))
                    .GetAwaiter()
                    .GetResult()
            );
            Assert.Same(outer, ZLinkStateLane.Current);
            Assert.Throws<InvalidOperationException>(() => outer.RunAsync(static () => 0));
        });
        Assert.Null(ZLinkStateLane.Current);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task IdleSynchronousTurn_ReusesTheCallersExecutionContext(bool fail)
    {
        await using var lane = new ZLinkStateLane();
        var ambient = new AsyncLocal<object?> { Value = new object() };
        var context = ExecutionContext.Capture();
        var value = ambient.Value;

        var failure = new InvalidOperationException("inline failure");
        var operation = lane.RunAsync(() =>
        {
            Assert.Same(value, ambient.Value);
            Assert.Same(lane, ZLinkStateLane.Current);
            if (fail)
                throw failure;
            return 42;
        });
        if (fail)
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await operation)
            );
        else
            Assert.Equal(42, await operation);

        Assert.Same(context, ExecutionContext.Capture());
        Assert.Same(value, ambient.Value);
        Assert.Null(ZLinkStateLane.Current);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SuppressedFlow_NestedInlineTurn_RestoresOuterLaneAndSuppression(bool fail)
    {
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();
        using (ExecutionContext.SuppressFlow())
        {
            var operation = outer.RunAsync(() =>
            {
                Assert.True(ExecutionContext.IsFlowSuppressed());
                var nested = inner.RunAsync(() =>
                {
                    Assert.Same(inner, ZLinkStateLane.Current);
                    if (fail)
                        throw new InvalidOperationException("suppressed inner failure");
                    return 42;
                });
                if (fail)
                    Assert.Throws<InvalidOperationException>(() => nested.GetAwaiter().GetResult());
                else
                    Assert.Equal(42, nested.GetAwaiter().GetResult());
                Assert.Same(outer, ZLinkStateLane.Current);
                Assert.Throws<InvalidOperationException>(() => outer.RunAsync(static () => 0));
                return 42;
            });
            Assert.True(operation.IsCompletedSuccessfully);
            Assert.Equal(42, operation.Result);
            Assert.True(ExecutionContext.IsFlowSuppressed());
            Assert.Null(ZLinkStateLane.Current);
            Assert.True(outer.TryPost(static () => { }));
            Assert.Null(ZLinkStateLane.Current);
            Assert.True(ExecutionContext.IsFlowSuppressed());
        }
    }

    [Fact]
    public async Task SuspendedTurn_PreservesLaneAcrossAwaitAndNestedLaneReentrancy()
    {
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var operation = outer.RunAsync(async () =>
        {
            entered.SetResult();
            Assert.Same(outer, ZLinkStateLane.Current);
            await release.Task.ConfigureAwait(false);
            Assert.Same(outer, ZLinkStateLane.Current);
            Assert.Throws<InvalidOperationException>(() => outer.RunAsync(static () => 0));
            await inner.RunAsync(() =>
            {
                Assert.Same(inner, ZLinkStateLane.Current);
                Assert.Throws<InvalidOperationException>(() => inner.RunAsync(static () => 0));
                return 42;
            });
            Assert.Same(outer, ZLinkStateLane.Current);
        });
        try
        {
            await entered.Task;
            Assert.Null(ZLinkStateLane.Current);
        }
        finally
        {
            release.TrySetResult();
            await operation;
        }
        Assert.Null(ZLinkStateLane.Current);
    }

    // ---- 기본 동작 -------------------------------------------------------------------

    [Fact]
    public async Task RunAsync_ReturnsTheResultOfTheWork()
    {
        await using var lane = new ZLinkStateLane();

        var result = await lane.RunAsync(() => 42);

        Assert.Equal(42, result);
    }

    [Fact]
    public async Task RunAsync_SurfacesAFailureToItsOwnCaller()
    {
        await using var lane = new ZLinkStateLane();

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await lane.RunAsync<int>(() => throw new InvalidOperationException("boom"))
        );
    }

    [Fact]
    public async Task RunAsync_KeepsServingAfterAWorkItemThrows()
    {
        await using var lane = new ZLinkStateLane();

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await lane.RunAsync<int>(() => throw new InvalidOperationException())
        );

        Assert.Equal(7, await lane.RunAsync(() => 7));
    }

    // ---- 소유권: 잠금 없이 안전한가 --------------------------------------------------

    [Fact]
    public async Task ConcurrentCallers_MutateUnsynchronizedStateWithoutLosingUpdates()
    {
        //  This is the whole point of the design: the dictionary is a plain Dictionary with no
        //  gate. If the lane did not serialize, this would corrupt or lose writes.
        await using var lane = new ZLinkStateLane();
        var state = new Dictionary<int, int>();
        const int callers = 32;
        const int perCaller = 50;

        await Task.WhenAll(
            Enumerable
                .Range(0, callers)
                .Select(caller =>
                    Task.Run(async () =>
                    {
                        for (var i = 0; i < perCaller; i++)
                        {
                            var key = (caller * perCaller) + i;
                            await lane.RunAsync(() => state[key] = key);
                        }
                    })
                )
        );

        Assert.Equal(callers * perCaller, await lane.RunAsync(() => state.Count));
    }

    [Fact]
    public async Task WorkItems_NeverOverlap()
    {
        await using var lane = new ZLinkStateLane();
        var inFlight = 0;
        var observedOverlap = false;

        await Task.WhenAll(
            Enumerable
                .Range(0, 64)
                .Select(_ =>
                    Task.Run(async () =>
                        await lane.RunAsync(() =>
                        {
                            if (Interlocked.Increment(ref inFlight) != 1)
                                observedOverlap = true;
                            Thread.SpinWait(200);
                            Interlocked.Decrement(ref inFlight);
                            return 0;
                        })
                    )
                )
        );

        Assert.False(observedOverlap);
    }

    [Fact]
    public async Task PostsFromOneCaller_RunInPostOrder()
    {
        await using var lane = new ZLinkStateLane();
        var order = new List<int>();

        for (var i = 0; i < 100; i++)
        {
            var value = i;
            _ = lane.RunAsync(() =>
            {
                order.Add(value);
                return ValueTask.CompletedTask;
            });
        }

        Assert.Equal(Enumerable.Range(0, 100), await lane.RunAsync(() => order.ToArray()));
    }

    [Fact]
    public async Task DrainingMoreThanOneBatch_StillRunsEveryItem()
    {
        //  One drain owner keeps the lane until the mailbox is empty. Every queued item runs.
        await using var lane = new ZLinkStateLane();
        var count = 0;

        for (var i = 0; i < 250; i++)
            _ = lane.RunAsync(() =>
            {
                count++;
                return ValueTask.CompletedTask;
            });

        Assert.Equal(250, await lane.RunAsync(() => count));
    }

    [Fact]
    public async Task EnqueueRacingWithDrainRelease_DoesNotStrandTheNextTurn()
    {
        var lane = new ZLinkStateLane();
        var count = 0;
        // A single producer repeatedly races the completion of its previous
        // turn with the drainer's empty-queue check. Multiple producers tend to
        // keep the queue nonempty and hide this idle-transition race.
        var producer = Task.Run(() =>
        {
            for (var index = 0; index < 1_000_000; index++)
                lane.RunAsync(() => ++count).GetAwaiter().GetResult();
        });

        await producer.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(1_000_000, count);
        await lane.DisposeAsync();
    }

    [Fact]
    public async Task ContendedSynchronousTurn_CompletesWithoutAnotherThreadPoolWorker()
    {
        //  A caller blocked on a queued turn occupies its ThreadPool worker. The thread that holds
        //  the lane must run that turn itself; a drain handed to another worker cannot start while
        //  every worker waits like this (#1384). The scheduling regression host runs this with one
        //  ThreadPool worker.
        await Task.Yield();
        await using var lane = new ZLinkStateLane();
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var owner = new Thread(() =>
            lane.RunAsync(() =>
                {
                    held.Set();
                    release.Wait();
                    return 0;
                })
                .AsTask()
                .GetAwaiter()
                .GetResult()
        )
        {
            IsBackground = true,
        };
        owner.Start();
        held.Wait();

        var queued = lane.RunAsync(() => 1).AsTask();
        release.Set();

        Assert.True(queued.Wait(TimeSpan.FromSeconds(10)));
        Assert.Equal(1, queued.Result);
        owner.Join();
    }

    // ---- 재진입: 행 대신 진단 가능한 실패 ---------------------------------------------

    [Fact]
    public async Task ReenteringTheSameLane_FailsInsteadOfHanging()
    {
        await using var lane = new ZLinkStateLane();

        var error = await lane.RunAsync(() =>
            Assert.Throws<InvalidOperationException>(() => lane.RunAsync(() => 1))
        );

        Assert.Contains("already runs on the state lane", error.Message);
    }

    [Fact]
    public async Task IsOnLane_IsTrueOnlyInsideATurn()
    {
        await using var lane = new ZLinkStateLane();

        Assert.False(lane.IsOnLane);
        Assert.True(await lane.RunAsync(() => lane.IsOnLane));
        Assert.False(lane.IsOnLane);
    }

    [Fact]
    public async Task ADifferentLane_IsEnterableFromInsideATurn()
    {
        //  Reentrancy is per lane. Two components must still be able to call each other.
        await using var outer = new ZLinkStateLane();
        await using var inner = new ZLinkStateLane();

        var result = await outer.RunAsync(() => inner.RunAsync(() => 5).AsTask().Result);

        Assert.Equal(5, result);
    }

    [Fact]
    public async Task IdleSynchronousTurn_DrainsInlineAndRestoresCallerContext()
    {
        await using var lane = new ZLinkStateLane();
        var caller = Environment.CurrentManagedThreadId;
        var operation = lane.RunAsync(() =>
        {
            Assert.True(lane.IsOnLane);
            return Environment.CurrentManagedThreadId;
        });
        Assert.True(operation.IsCompletedSuccessfully);
        Assert.Equal(caller, await operation);
        Assert.Null(ZLinkStateLane.Current);
    }

    [Fact]
    public async Task InlineDrain_DoesNotPassAnEarlierSuspendedTurn()
    {
        await using var lane = new ZLinkStateLane();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>();
        _ = lane.RunAsync(async () =>
        {
            started.SetResult();
            await release.Task;
            order.Add(1);
        });
        await started.Task;
        var second = lane.RunAsync(() => order.Add(2));
        Assert.False(second.IsCompleted);
        release.SetResult();
        await second;
        Assert.Equal(new[] { 1, 2 }, order);
        Assert.Null(ZLinkStateLane.Current);
    }

    // ---- 종료 ------------------------------------------------------------------------

    [Fact]
    public async Task DisposeAsync_WaitsForQueuedWork()
    {
        var lane = new ZLinkStateLane();
        var completed = 0;

        for (var i = 0; i < 200; i++)
            _ = lane.RunAsync(() =>
            {
                completed++;
                return ValueTask.CompletedTask;
            });

        await lane.DisposeAsync();

        Assert.Equal(200, completed);
    }

    [Fact]
    public async Task RunAsync_AfterDispose_Throws()
    {
        var lane = new ZLinkStateLane();
        await lane.DisposeAsync();

        Assert.Throws<ObjectDisposedException>(() => lane.RunAsync(() => 1));
    }

    [Fact]
    public async Task AsynchronousPost_AfterDispose_PreservesRefusalInCompletion()
    {
        var lane = new ZLinkStateLane();
        await lane.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await lane.RunAsync(() => ValueTask.CompletedTask)
        );
    }

    [Fact]
    public async Task DisposeAsync_IsIdempotent()
    {
        var lane = new ZLinkStateLane();

        await lane.DisposeAsync();
        await lane.DisposeAsync();
    }
}
