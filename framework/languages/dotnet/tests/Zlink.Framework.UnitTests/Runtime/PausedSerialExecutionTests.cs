using System.Collections.Concurrent;

namespace Zlink.Framework.UnitTests;

public sealed class PausedSerialExecutionTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task DestroyedActorResumesStartedTurnButRejectsNewPayload(
        bool shared,
        bool lifecycle
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var actor = new ZLinkActorRuntimeState("destroy-during-yield");
        var record = new ActorExecutionRecord(actor);
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared
        );
        var suspended = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completeIo = new TaskCompletionSource();
        var resumed = false;
        async ValueTask Handle(CancellationToken ct)
        {
            var turn = ZLinkSerialTurn.Current!;
            turn.Item.AcceptedState = record;
            suspended.TrySetResult();
            await turn.YieldFrameworkCallAsync(_ => new ValueTask(completeIo.Task), ct);
            Assert.Same(turn, ZLinkSerialTurn.Current);
            resumed = true;
        }
        Task running;
        if (lifecycle)
            running = queue.RunLifecycleAsync(Handle, CancellationToken.None).AsTask();
        else
        {
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    Handle,
                    false,
                    out var item,
                    executionState: record
                )
            );
            running = item.Completion;
        }
        try
        {
            await suspended.Task.WaitAsync(TimeSpan.FromSeconds(5));
            actor.ClearAfterDestroy();
            Assert.Equal(ZLinkObjectExecutionStatus.Stopped, actor.ExecutionStatus);
            completeIo.TrySetResult();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(resumed);
            var newPayloadRan = false;
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    newPayloadRan = true;
                    return ValueTask.CompletedTask;
                },
                false,
                out var next,
                executionState: record
            );
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                next.Completion.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.False(newPayloadRan);
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            completeIo.TrySetResult();
            await actor.InvalidateRuntimeGenerationAfterDispatchesAsync();
        }
    }

    private sealed class ActorExecutionRecord(ZLinkActorRuntimeState actor)
        : IZLinkObjectExecutionRecord
    {
        public ZLinkObjectExecutionStatus ExecutionStatus => actor.ExecutionStatus;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LifecycleYieldResumeWaitsForLocationRecovery(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: () => status
        );
        var started = new TaskCompletionSource<Task>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completeIo = new TaskCompletionSource();
        var resumed = false;
        queue.GateOperation = operation =>
        {
            if (operation == ZLinkSerialGateOperation.PausedRestored)
                paused.TrySetResult();
        };
        var running = queue
            .RunLifecycleAsync(
                async ct =>
                {
                    var turn = ZLinkSerialTurn.Current!;
                    started.TrySetResult(turn.Suspended);
                    await turn.YieldFrameworkCallAsync(_ => new ValueTask(completeIo.Task), ct);
                    resumed = true;
                },
                CancellationToken.None
            )
            .AsTask();
        try
        {
            await (await started.Task.WaitAsync(TimeSpan.FromSeconds(5))).WaitAsync(
                TimeSpan.FromSeconds(5)
            );
            status = ZLinkObjectExecutionStatus.Paused;
            completeIo.TrySetResult();
            await paused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(resumed);
            Assert.False(running.IsCompleted);
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(resumed);
        }
        finally
        {
            queue.GateOperation = null;
            status = ZLinkObjectExecutionStatus.Allowed;
            completeIo.TrySetResult();
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RestorePrependsAfterPredecessorRemoval(bool shared, bool removeHead)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        var status = ZLinkObjectExecutionStatus.Allowed;
        var setupComplete = false;
        var selectedAtInvoke = false;
        var restored = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>();
        await using var queue = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: () => status
        );
        queue.GateOperation = operation =>
        {
            if (operation == ZLinkSerialGateOperation.PausedRestored)
                restored.TrySetResult();
        };
        ZLinkSerialWorkItem Post(int value)
        {
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    _ =>
                    {
                        order.Add(value);
                        return ValueTask.CompletedTask;
                    },
                    false,
                    out var item,
                    ready: () => setupComplete
                )
            );
            return item;
        }
        var head = Post(1);
        var previous = Post(2);
        var selected = Post(3);
        var tail = Post(4);
        queue.ConsumerSelected = () =>
        {
            if (selected.Next is not null)
                return;
            queue.ConsumerSelected = null;
            status = ZLinkObjectExecutionStatus.Paused;
            selectedAtInvoke = true;
        };
        // Only the selected item may pass the paused prefix at this boundary.
        selected.ExecutionAllowed = () =>
        {
            if (!selectedAtInvoke)
                return ZLinkObjectExecutionStatus.Allowed;
            selectedAtInvoke = false;
            var admission = queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    order.Add(5);
                    return ValueTask.CompletedTask;
                },
                out var rejected
            );
            Assert.Equal(ZLinkSerialPostAdmission.Closed, admission);
            Assert.Null(rejected);
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                queue.Post(_ => ValueTask.CompletedTask, false, CancellationToken.None)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            queue._applicationQueue.Remove(previous, head);
            previous.ReleaseForRelocation(exception =>
                throw new InvalidOperationException("Withdrawal failed.", exception)
            );
            if (removeHead)
            {
                queue._applicationQueue.Remove(head, null);
                head.ReleaseForRelocation(exception =>
                    throw new InvalidOperationException("Withdrawal failed.", exception)
                );
            }
            selected.ExecutionAllowed = () => status;
            return ZLinkObjectExecutionStatus.Paused;
        };
        status = ZLinkObjectExecutionStatus.Paused;
        setupComplete = true;
        try
        {
            queue.NotifyReadiness();
            await restored.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Equal(
                removeHead ? new[] { selected, tail } : new[] { selected, head, tail },
                queue._applicationQueue.ToArray()
            );
            Assert.Equal(removeHead ? 2 : 3, queue._applicationQueue.Count);
            Assert.Equal(removeHead ? 2 : 3, queue.ApplicationPendingCount);
            Assert.False(selected.Completion.IsCompleted);
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await Task.WhenAll(head.Completion, selected.Completion, tail.Completion)
                .WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(removeHead ? new[] { 3, 4 } : new[] { 3, 1, 4 }, order);
        }
        finally
        {
            queue.ConsumerSelected = null;
            queue.GateOperation = null;
            if (!selected.Completion.IsCompleted)
            {
                queue._applicationQueue.Clear();
                foreach (var pending in new[] { head, selected, tail })
                {
                    pending.Next = null;
                    if (!pending.Completion.IsCompleted)
                        queue._applicationQueue.Enqueue(pending);
                }
            }
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedRestoreSerializesWithProducerAdmission(bool member)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        var setupComplete = false;
        var order = new List<int>();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        await using var owner = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedGate: true
        );
        await using var queue = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: !member,
            sharedOwner: member ? owner : null,
            executionAllowed: () => status
        );
        var gate = queue._admissionGate;
        var restored = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var publish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    order.Add(0);
                    return ValueTask.CompletedTask;
                },
                false,
                out var selected,
                ready: () => setupComplete
            )
        );
        selected.ExecutionAllowed = () => ZLinkObjectExecutionStatus.Allowed;
        queue.ConsumerSelected = () =>
        {
            queue.ConsumerSelected = null;
            selected.ExecutionAllowed = () => status;
            status = ZLinkObjectExecutionStatus.Paused;
            publish.TrySetResult();
        };
        queue.GateOperation = operation =>
        {
            if (operation == ZLinkSerialGateOperation.PausedRestored)
                restored.TrySetResult(Monitor.IsEntered(gate));
        };
        var producer = Task.Run(async () =>
        {
            await publish.Task;
            for (var i = 1; i <= 32; i++)
            {
                var value = i;
                var admission = queue.TryPostApplicationWithAdmission(
                    _ =>
                    {
                        order.Add(value);
                        return ValueTask.CompletedTask;
                    },
                    out var item
                );
                Assert.Equal(ZLinkSerialPostAdmission.Closed, admission);
                Assert.Null(item);
            }
        });
        try
        {
            status = ZLinkObjectExecutionStatus.Paused;
            setupComplete = true;
            queue.NotifyReadiness();
            var lockHeld = await restored.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await producer.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.True(lockHeld, "Paused restoration must hold the mailbox admission gate.");
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                queue.Post(_ => ValueTask.CompletedTask, false, CancellationToken.None)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            Assert.Equal(1, queue.ApplicationPendingCount);
            Assert.Equal(1, queue._applicationQueue.Count);
            Assert.Equal(new[] { selected }, queue._applicationQueue.ToArray());
            Assert.Empty(order);
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await selected.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new[] { 0 }, order);
        }
        finally
        {
            queue.ConsumerSelected = null;
            queue.GateOperation = null;
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    [Fact]
    public async Task A_queue_that_opens_during_selection_starts_its_first_item_first()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var order = new ConcurrentQueue<int>();
        ZLinkSerialWorkItem? first = null;
        var ready = false;
        var open = false;
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
            {
                var allowed = Volatile.Read(ref open);
                // The queue opens right after its first item was held.
                if (Volatile.Read(ref ready) && ReferenceEquals(item, Volatile.Read(ref first)))
                    Volatile.Write(ref open, true);
                return allowed;
            },
            sharedGate: true
        );
        Assert.Equal(ZLinkSerialPostAdmission.Accepted, Post(1, out var head));
        Volatile.Write(ref first, head);
        Assert.Equal(ZLinkSerialPostAdmission.Accepted, Post(2, out var second));

        Volatile.Write(ref ready, true);
        queue.NotifyReadiness();

        await Task.WhenAll(head.Completion, second.Completion).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[] { 1, 2 }, order);

        ZLinkSerialPostAdmission Post(int number, out ZLinkSerialWorkItem item) =>
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    order.Enqueue(number);
                    return ValueTask.CompletedTask;
                },
                false,
                out item
            );
    }

    // The third item, a mailbox, needs no opened queue, so a scan can end there after both others
    // were held.
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task A_queue_that_opens_at_any_question_selects_its_first_item_first(int question)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        var asked = 0;
        await using var queue = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item => !item.ReservationHeld || ++asked > question,
            sharedGate: true
        );
        await using var member = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedOwner: queue
        );
        // No consumer runs here: the test is the only one to select.
        var pending = queue._applicationQueue;
        var first = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        var second = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        var mailbox = new ZLinkSerialWorkItem(member);
        pending.Enqueue(first);
        pending.Enqueue(second);
        pending.Enqueue(mailbox);
        try
        {
            Assert.True(queue.TryDequeueNextUnderLock(out var selected));
            Assert.NotSame(second, selected);
            if (ReferenceEquals(selected, mailbox))
                Assert.True(queue.TryDequeueNextUnderLock(out selected));
            Assert.Same(first, selected);
        }
        finally
        {
            pending.Clear();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PauseAfterSelectionRestoresHeadBeforePreviouslyPausedItem(int placement)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        await using var owner = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedGate: true
        );
        var status = ZLinkObjectExecutionStatus.Allowed;
        var setupComplete = false;
        var headReady = false;
        var order = new List<int>();
        await using var queue = new ZLinkSerialExecutionQueue(
            runner,
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: placement == 1,
            sharedOwner: placement == 2 ? owner : null,
            executionAllowed: () => status
        );
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    _ =>
                    {
                        order.Add(1);
                        return ValueTask.CompletedTask;
                    },
                    false,
                    out var head,
                    ready: () => headReady && setupComplete
                )
            );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    _ =>
                    {
                        order.Add(2);
                        return ValueTask.CompletedTask;
                    },
                    false,
                    out var selected,
                    ready: () => setupComplete
                )
            );
            selected.ExecutionAllowed = () => ZLinkObjectExecutionStatus.Allowed;
            queue.ConsumerSelected = () =>
            {
                if (selected.Next is not null)
                    return;
                queue.ConsumerSelected = null;
                selected.ExecutionAllowed = () => status;
                status = ZLinkObjectExecutionStatus.Paused;
                paused.TrySetResult();
            };
            headReady = true;
            status = ZLinkObjectExecutionStatus.Paused;
            setupComplete = true;
            queue.NotifyReadiness();
            await paused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.False(head.Completion.IsCompleted);
            Assert.False(selected.Completion.IsCompleted);
            Assert.Empty(order);
            Assert.Equal(2, queue.ApplicationPendingCount);
            Assert.Equal(new[] { selected, head }, queue._applicationQueue.ToArray());
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await Task.WhenAll(head.Completion, selected.Completion)
                .WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(new[] { 2, 1 }, order);
            Assert.Equal(0, queue.ApplicationPendingCount);
        }
        finally
        {
            queue.ConsumerSelected = null;
            headReady = true;
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false, false, 0)]
    [InlineData(true, false, 0)]
    [InlineData(false, true, 0)]
    [InlineData(true, true, 0)]
    [InlineData(false, false, 1)]
    [InlineData(true, false, 1)]
    [InlineData(false, false, 2)]
    [InlineData(true, false, 2)]
    public async Task YieldResumeIsHeldAtSelectionAndInvoke(
        bool shared,
        bool pauseAfterSelection,
        int terminal
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        ZLinkSerialWorkItem? resumeCandidate = null;
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
            {
                if (!item.ReservationHeld && item.Mailbox is null)
                    resumeCandidate = item;
                return item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused;
            },
            sharedGate: shared,
            executionAllowed: () => status
        );
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Inline completion fixes publication before the following lifecycle observation.
        var completeIo = new TaskCompletionSource();
        var resumed = 0;
        var headReady = false;
        try
        {
            var running = queue
                .RunAsync(
                    async ct =>
                    {
                        started.TrySetResult();
                        await ZLinkSerialTurn
                            .Current!.YieldFrameworkCallAsync(
                                _ => new ValueTask(completeIo.Task),
                                ct
                            )
                            .ConfigureAwait(false);
                        resumed++;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            queue.TryPostApplicationWithAdmission(
                _ => ValueTask.CompletedTask,
                false,
                out var head,
                ready: () => headReady
            );
            if (pauseAfterSelection)
                queue.ConsumerSelected = () =>
                {
                    if (resumeCandidate is null || resumeCandidate.Next is not null)
                        return;
                    queue.ConsumerSelected = null;
                    status = ZLinkObjectExecutionStatus.Paused;
                    paused.TrySetResult();
                };
            else
                status = ZLinkObjectExecutionStatus.Paused;
            completeIo.TrySetResult();
            if (pauseAfterSelection)
                await paused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.False(running.IsCompleted);
            Assert.Equal(0, resumed);
            Assert.Equal(2, queue.ApplicationPendingCount);
            Assert.Same(pauseAfterSelection ? resumeCandidate : head, queue._applicationQueue.Head);
            headReady = true;
            status = terminal switch
            {
                1 => ZLinkObjectExecutionStatus.Stopped,
                2 => ZLinkObjectExecutionStatus.OwnershipLost,
                _ => ZLinkObjectExecutionStatus.Allowed,
            };
            queue.NotifyReadiness();
            if (terminal == 0)
            {
                await running.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, resumed);
            }
            else
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    running.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(
                    terminal == 2
                        ? ZLinkFrameworkErrorKind.NotFound
                        : ZLinkFrameworkErrorKind.ShuttingDown,
                    error.Kind
                );
                Assert.Contains(
                    terminal == 2 ? "no longer owns execution" : "Spot is closed",
                    error.Message
                );
                Assert.Equal(0, resumed);
            }
            if (terminal == 1)
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    head.Completion.WaitAsync(TimeSpan.FromSeconds(5))
                );
            else if (terminal == 2)
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    head.Completion.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            }
            else
                await head.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, queue.ApplicationPendingCount);
        }
        finally
        {
            queue.ConsumerSelected = null;
            status = ZLinkObjectExecutionStatus.Allowed;
            headReady = true;
            completeIo.TrySetResult();
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AcceptedClaimIsRestoredBeforeRecoveryWake(bool shared)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        var ready = false;
        var releases = 0;
        var calls = 0;
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                ready && item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: () => status
        );
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                queue.TryPostAccepted(
                    ReadOnlyMemory<byte>.Empty,
                    _ =>
                    {
                        calls++;
                        return ValueTask.CompletedTask;
                    },
                    () => releases++,
                    out var item
                )
            );
            queue.ConsumerSelected = () =>
            {
                if (item.Next is not null)
                    return;
                queue.ConsumerSelected = null;
                status = ZLinkObjectExecutionStatus.Paused;
                paused.TrySetResult();
            };
            ready = true;
            queue.NotifyReadiness();
            await paused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.False(item.Completion.IsCompleted);
            Assert.Equal(0, calls);
            Assert.Equal(0, releases);
            Assert.Equal(1, queue.ApplicationPendingCount);
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
            await item.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, calls);
            Assert.Equal(0, releases);
            // A leaked accepted-operation claim would prevent this seal from completing.
            await queue
                .SealRelocationAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            queue.ConsumerSelected = null;
            ready = true;
            status = ZLinkObjectExecutionStatus.Allowed;
            queue.NotifyReadiness();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task ClosedOrSealedOwnerStillRejectsYieldResume(bool shared, bool seal)
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: () => status
        );
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completeIo = new TaskCompletionSource();
        var resumed = false;
        try
        {
            var running = queue
                .RunAsync(
                    async ct =>
                    {
                        started.TrySetResult();
                        await ZLinkSerialTurn
                            .Current!.YieldFrameworkCallAsync(
                                _ => new ValueTask(completeIo.Task),
                                ct
                            )
                            .ConfigureAwait(false);
                        resumed = true;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            if (seal)
            {
                await queue.SealRelocationAsync(CancellationToken.None);
            }
            else
                queue.Complete();
            completeIo.TrySetResult();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                running.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
            Assert.Contains(seal ? "sealed for relocation" : "Spot is closed", error.Message);
            Assert.DoesNotContain("queue is closed", error.Message);
            Assert.False(resumed);
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            status = ZLinkObjectExecutionStatus.Allowed;
            completeIo.TrySetResult();
            queue.NotifyReadiness();
        }
    }

    public enum YieldResumeTerminal
    {
        OwnershipLostThenComplete,
        NormalCloseThenOwnershipLost,
        RelocatedSource,
        RelocatedSourceThenComplete,
    }

    [Theory]
    [InlineData(false, YieldResumeTerminal.OwnershipLostThenComplete)]
    [InlineData(true, YieldResumeTerminal.OwnershipLostThenComplete)]
    [InlineData(false, YieldResumeTerminal.NormalCloseThenOwnershipLost)]
    [InlineData(true, YieldResumeTerminal.NormalCloseThenOwnershipLost)]
    [InlineData(false, YieldResumeTerminal.RelocatedSource)]
    [InlineData(true, YieldResumeTerminal.RelocatedSource)]
    [InlineData(false, YieldResumeTerminal.RelocatedSourceThenComplete)]
    [InlineData(true, YieldResumeTerminal.RelocatedSourceThenComplete)]
    public async Task Yielded_turn_resume_preserves_ownership_loss_close_and_relocation_outcomes(
        bool shared,
        YieldResumeTerminal terminal
    )
    {
        using var errors = new ZLinkRuntimeErrorSink();
        var status = ZLinkObjectExecutionStatus.Allowed;
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared,
            executionAllowed: () => status
        );
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completeIo = new TaskCompletionSource();
        var resumed = false;
        try
        {
            var useLifecycle = terminal == YieldResumeTerminal.OwnershipLostThenComplete;
            Func<CancellationToken, ValueTask> body = async ct =>
            {
                started.TrySetResult();
                await ZLinkSerialTurn
                    .Current!.YieldFrameworkCallAsync(_ => new ValueTask(completeIo.Task), ct)
                    .ConfigureAwait(false);
                resumed = true;
            };
            var running = (
                useLifecycle
                    ? queue.RunLifecycleAsync(body, CancellationToken.None)
                    : queue.RunAsync(body, CancellationToken.None)
            ).AsTask();
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await (
                useLifecycle
                    ? queue.RunAsync(_ => ValueTask.CompletedTask, CancellationToken.None)
                    : queue.RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None)
            )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));

            switch (terminal)
            {
                case YieldResumeTerminal.OwnershipLostThenComplete:
                    status = ZLinkObjectExecutionStatus.OwnershipLost;
                    queue.Complete();
                    break;
                case YieldResumeTerminal.NormalCloseThenOwnershipLost:
                    queue.Complete();
                    status = ZLinkObjectExecutionStatus.OwnershipLost;
                    break;
                case YieldResumeTerminal.RelocatedSource:
                    await queue.SealRelocationAsync(CancellationToken.None);
                    status = ZLinkObjectExecutionStatus.OwnershipLost;
                    break;
                case YieldResumeTerminal.RelocatedSourceThenComplete:
                    await queue.SealRelocationAsync(CancellationToken.None);
                    status = ZLinkObjectExecutionStatus.OwnershipLost;
                    queue.Complete();
                    break;
            }

            completeIo.TrySetResult();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                running.WaitAsync(TimeSpan.FromSeconds(5))
            );
            var expectedKind =
                terminal == YieldResumeTerminal.OwnershipLostThenComplete
                    ? ZLinkFrameworkErrorKind.NotFound
                    : ZLinkFrameworkErrorKind.ShuttingDown;
            Assert.Equal(expectedKind, error.Kind);
            Assert.Contains(
                terminal switch
                {
                    YieldResumeTerminal.OwnershipLostThenComplete => "no longer owns execution",
                    YieldResumeTerminal.RelocatedSource => "sealed for relocation",
                    _ => "Spot is closed",
                },
                error.Message
            );
            Assert.False(resumed);
        }
        finally
        {
            status = ZLinkObjectExecutionStatus.Allowed;
            completeIo.TrySetResult();
            queue.NotifyReadiness();
        }
    }
}
