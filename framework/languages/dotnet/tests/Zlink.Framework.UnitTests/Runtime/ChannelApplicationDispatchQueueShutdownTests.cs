using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ChannelApplicationDispatchQueueShutdownTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Retained_dispatches_finish_and_report_before_disposal(bool reporterThrows)
    {
        var started = new TaskCompletionSource[2];
        var release = new TaskCompletionSource[2];
        for (var i = 0; i < 2; i++)
        {
            started[i] = new(TaskCreationOptions.RunContinuationsAsynchronously);
            release[i] = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        var failure = new InvalidOperationException("retained dispatch failed");
        var reportingFailure = new InvalidOperationException("retained reporting failed");
        var audit = new AuditRuntimeFailureReporter();
        var finished = 0;
        var replyGate = new ZLinkChannelReplyGate();
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "retained-shutdown",
            reporterThrows ? new ThrowingReporter(reportingFailure) : audit,
            CancellationToken.None,
            CancellationToken.None,
            (index, _) => DispatchAsync(index),
            _ => Assert.Fail("Accepted record was rejected"),
            replyGate: replyGate
        );
        Task? disposal = null;
        try
        {
            Assert.True(queue.TryEnqueue(0, CancellationToken.None));
            await started[0].Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(queue.TryEnqueue(1, CancellationToken.None));
            await started[1].Task.WaitAsync(TimeSpan.FromSeconds(5));
            disposal = queue.DisposeAsync().AsTask();
            Assert.False(disposal.IsCompleted);
            release[1].TrySetResult();
            await replyGate.TryInvokeAsync(() => { });
            Assert.False(disposal.IsCompleted);
        }
        finally
        {
            release[0].TrySetResult();
            release[1].TrySetResult();
            disposal ??= queue.DisposeAsync().AsTask();
            if (reporterThrows)
            {
                var error = await Assert.ThrowsAnyAsync<Exception>(() =>
                    disposal.WaitAsync(TimeSpan.FromSeconds(5))
                );
                var errors = Assert.IsType<AggregateException>(error).Flatten().InnerExceptions;
                Assert.Contains(failure, errors);
                Assert.Contains(reportingFailure, errors);
            }
            else
                await disposal.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.Equal(2, Volatile.Read(ref finished));
        if (!reporterThrows)
            Assert.Same(failure, Assert.Single(audit.Failures));
        Assert.False(await replyGate.TryInvokeAsync(() => Assert.Fail("Reply gate stayed open")));

        async ValueTask DispatchAsync(int index)
        {
            started[index].TrySetResult();
            try
            {
                await release[index].Task;
                if (index == 0)
                    throw failure;
            }
            finally
            {
                Interlocked.Increment(ref finished);
            }
        }
    }

    [Fact]
    public async Task Dispose_waits_for_in_flight_dispatch_without_its_own_time_budget()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finished = 0;
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "shutdown-test",
            new AuditRuntimeFailureReporter(),
            CancellationToken.None,
            CancellationToken.None,
            async (_, _) =>
            {
                started.SetResult();
                await Task.Delay(TimeSpan.FromMilliseconds(1500));
                Volatile.Write(ref finished, 1);
            },
            _ => { }
        );

        queue.TryEnqueue(1, CancellationToken.None);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await queue.DisposeAsync();

        Assert.Equal(1, Volatile.Read(ref finished));
    }

    [Fact]
    public async Task Queue_built_in_a_state_lane_turn_dispatches_off_that_lane()
    {
        // A fanout subscriber registers its dispatch queue inside a state-lane turn. A handler
        // dispatched by that queue must be able to call runtime surfaces that enter the same
        // lane (06-state-ownership-and-lanes §6 type 2).
        var lane = new ZLinkStateLane();
        var onLane = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var queue = await lane.RunAsync(() =>
            new ZLinkChannelApplicationDispatchQueue<int>(
                "lane-test",
                new AuditRuntimeFailureReporter(),
                CancellationToken.None,
                CancellationToken.None,
                (_, _) =>
                {
                    onLane.SetResult(lane.IsOnLane);
                    return ValueTask.CompletedTask;
                },
                _ => { }
            )
        );

        queue.TryEnqueue(1, CancellationToken.None);

        Assert.False(await onLane.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        await queue.DisposeAsync();
        await lane.DisposeAsync();
    }

    [Fact]
    public async Task Reporter_failure_is_observable_and_does_not_skip_owned_cleanup()
    {
        var dispatchFailure = new InvalidOperationException("dispatch failed");
        var reportingFailure = new InvalidOperationException("reporting failed");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rejected = 0;
        var replyGate = new ZLinkChannelReplyGate();
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "failed-reporter-test",
            new ThrowingReporter(reportingFailure),
            CancellationToken.None,
            CancellationToken.None,
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task;
                throw dispatchFailure;
            },
            _ => Interlocked.Increment(ref rejected),
            replyGate: replyGate
        );
        Assert.True(queue.TryEnqueue(1, CancellationToken.None));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var disposal = queue.DisposeAsync().AsTask();
        Assert.False(queue.TryEnqueue(2, CancellationToken.None));
        release.TrySetResult();
        var failure = await Assert.ThrowsAnyAsync<Exception>(() =>
            disposal.WaitAsync(TimeSpan.FromSeconds(5))
        );
        var aggregate = Assert.IsType<AggregateException>(failure).Flatten();
        Assert.Contains(dispatchFailure, aggregate.InnerExceptions);
        Assert.Contains(reportingFailure, aggregate.InnerExceptions);
        Assert.Equal(1, rejected);
        Assert.False(await replyGate.TryInvokeAsync(() => Assert.Fail("Reply gate stayed open")));
    }

    private sealed class ThrowingReporter(Exception failure) : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception) => throw failure;

        public void ReportUnhandledCallbackException(Exception exception) => throw failure;

        public void ReportRuntimeTaskException(string taskName, Exception exception) =>
            throw failure;
    }

    [Fact]
    public void Host_relocation_section_14_mesh_observation()
    {
        using var first = new ZLinkBackendRouteReceived([], null, null, null, null);
        using var second = new ZLinkBackendRouteReceived([], null, null, null, null);
        var claim = new ZLinkProcessExecutionPool.MeshPending
        {
            Routes = new ZLinkProcessExecutionPool.RouteBatch(2) { first, second },
        };
        first.StartHandler("Alpha");
        second.StartHandler("Beta");
        var calls = new ZLinkProcessExecutionPool.RunningCalls();
        var ticket = calls.Start(Environment.TickCount64, "mesh", claim);
        var items = new List<string>();
        calls.Collect(items, null);
        Assert.Collection(
            items,
            item => Assert.Contains("Alpha", item),
            item => Assert.Contains("Beta", item)
        );
        first.Dispose();
        items.Clear();
        calls.Collect(items, null);
        Assert.Contains("Beta", Assert.Single(items));
        second.Dispose();
        calls.Finish(ticket);
        items.Clear();
        calls.Collect(items, null);
        Assert.Empty(items);
    }

    [Fact]
    public void Host_relocation_section_14_observation_order()
    {
        var calls = new ZLinkProcessExecutionPool.RunningCalls();
        var first = calls.Start(Environment.TickCount64);
        calls.Finish(first);
        var next = calls.Start(Environment.TickCount64);
        Assert.Equal(first.Index, next.Index);
        calls.Finish(first);
        var running = new List<string>();
        calls.Collect(running, "channel");
        Assert.Single(running);
        calls.Finish(next);
        running.Clear();
        calls.Collect(running, "channel");
        Assert.Empty(running);
    }

    [Fact]
    public async Task Host_relocation_section_14_dispatch_order()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var deadline = new CancellationTokenSource();
        var rejected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var replyGate = new ZLinkChannelReplyGate();
        var reporter = new AuditRuntimeFailureReporter();
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "deadline-test",
            reporter,
            CancellationToken.None,
            deadline.Token,
            async (_, _) =>
            {
                started.SetResult();
                await release.Task;
                terminal.TrySetResult();
            },
            _ => rejected.TrySetResult(),
            replyGate: replyGate
        );

        queue.TryEnqueue(1, CancellationToken.None);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var dispose = queue.DisposeAsync().AsTask();
        Assert.False(queue.TryEnqueue(2, CancellationToken.None));
        deadline.Cancel();
        try
        {
            var items = new List<string>();
            ZLinkProcessExecutionPool.CollectRunning(reporter, items);
            Assert.Contains(items, item => item.Contains("deadline-test"));
            Assert.False(dispose.IsCompleted);
            Assert.True(replyGate.TryInvoke(static () => { }));
        }
        finally
        {
            release.SetResult();
        }
        await dispose.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(replyGate.TryInvoke(static () => Assert.Fail("Reply gate stayed open")));
        await terminal.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await rejected.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void ChannelReplyGate_LeavesTheTimeUntilItsEarliestDeadline()
    {
        var clock = new ControllableTimeProvider();
        var clockReads = 0;
        clock.TimestampRead = () => clockReads++;
        var gate = new ZLinkChannelReplyGate();

        Assert.Null(gate.Remaining);

        gate.LimitDeadline(TimeSpan.FromMilliseconds(200), clock);
        gate.LimitDeadline(TimeSpan.FromMilliseconds(500), clock);
        Assert.Equal(0, clockReads);

        clock.AdvanceMonotonic(TimeSpan.FromMilliseconds(190));
        Assert.Equal(TimeSpan.FromMilliseconds(10), gate.Remaining);

        clock.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        Assert.Equal(TimeSpan.Zero, gate.Remaining);
    }

    [Fact]
    public async Task ChannelReplyGate_ConcurrentReplyAndClose_NeverHangsOrRunsAfterClose()
    {
        for (var round = 0; round < TestRepeat.Count(500); round++)
        {
            var gate = new ZLinkChannelReplyGate();
            var active = 0;
            var entered = 0;
            var finished = 0;
            var ranAfterCloseReturned = 0;
            var closeReturned = 0;
            var firstReplyEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var releaseHeldReply = new ManualResetEventSlim(false);
            var closeInvoked = new TaskCompletionSource<Task>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );

            var held = Task.Run(() =>
                gate.TryInvoke(() =>
                {
                    Interlocked.Increment(ref entered);
                    Interlocked.Increment(ref active);
                    firstReplyEntered.TrySetResult();
                    releaseHeldReply.Wait();
                    Interlocked.Decrement(ref active);
                    Interlocked.Increment(ref finished);
                    if (Volatile.Read(ref closeReturned) != 0)
                        Interlocked.Exchange(ref ranAfterCloseReturned, 1);
                })
            );

            var workers = Enumerable
                .Range(0, 4)
                .Select(_ =>
                    Task.Run(async () =>
                    {
                        await firstReplyEntered.Task;
                        for (var i = 0; i < 64; i++)
                        {
                            gate.TryInvoke(() =>
                            {
                                Interlocked.Increment(ref entered);
                                Interlocked.Increment(ref active);
                                Thread.SpinWait(10);
                                Interlocked.Decrement(ref active);
                                Interlocked.Increment(ref finished);
                                if (Volatile.Read(ref closeReturned) != 0)
                                    Interlocked.Exchange(ref ranAfterCloseReturned, 1);
                            });
                        }
                    })
                )
                .ToArray();

            var closeTask = Task.Run(async () =>
            {
                await firstReplyEntered.Task;
                var drained = gate.CloseAsync().AsTask();
                closeInvoked.SetResult(drained);
                await drained;
                Volatile.Write(ref closeReturned, 1);
            });

            try
            {
                // Check the gate's own completion while the first reply is still held.
                var drained = await closeInvoked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(drained.IsCompleted);
            }
            finally
            {
                releaseHeldReply.Set();
                await Task.WhenAll(workers.Append(held).Append(closeTask))
                    .WaitAsync(TimeSpan.FromSeconds(5));
            }

            Assert.Equal(0, Volatile.Read(ref active));
            Assert.Equal(Volatile.Read(ref entered), Volatile.Read(ref finished));
            Assert.Equal(0, Volatile.Read(ref ranAfterCloseReturned));
            Assert.False(
                gate.TryInvoke(() => Assert.Fail("Reply executed after CloseAsync returned."))
            );
        }
    }

    [Fact]
    public async Task ClientServer_SyncBlockedHandler_DoesNotBlockOtherMessagesOnSameChannel()
    {
        var probe = new SyncBlockProbe();
        var serverServices = new ServiceCollection();
        serverServices.AddSingleton(probe);
        serverServices.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddRequestHandler<SyncBlockingRequestHandler, BlockRequest, BlockReply>();
        });
        await using var server = serverServices.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var endpoint = serverRuntime
            .GetListenerStatus(ZLinkListenerKind.ClientServer, "work")
            .Endpoint!;

        var clientServices = new ServiceCollection();
        clientServices.AddZLinkFramework(options =>
            options.AddClientServerChannel("work").Client().Connect(endpoint)
        );
        await using var client = clientServices.BuildServiceProvider();
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var routeClient = client.GetRequiredService<IZLinkRouteClient>();
            var blocked = routeClient
                .RequestToChannel("work", new BlockRequest(1, Hold: true))
                .Timeout(TimeSpan.FromSeconds(10))
                .Async<BlockReply>()
                .AsTask();
            await probe.BlockedEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // While request #1 is synchronously blocking a worker thread, other requests
            // on the same ClientServer channel must still finish (spec 08 §4.3).
            var second = await routeClient
                .RequestToChannel("work", new BlockRequest(2, Hold: false))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<BlockReply>()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(2, second.Id);
            Assert.False(blocked.IsCompleted);

            probe.Release();
            var first = await blocked.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, first.Id);
        }
        finally
        {
            probe.Release();
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ChannelDispatchQueue_SameBatchBlockedFirstItem_RunsSecondItemOnAnotherWorker()
    {
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseFirst = new ManualResetEventSlim(false);
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "same-batch-parallel",
            new AuditRuntimeFailureReporter(),
            CancellationToken.None,
            CancellationToken.None,
            (item, _) =>
            {
                if (item == 1)
                {
                    firstEntered.TrySetResult();
                    Assert.True(releaseFirst.Wait(TimeSpan.FromSeconds(5)));
                }
                else
                {
                    secondCompleted.TrySetResult();
                }
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );
        try
        {
            Assert.True(queue.TryEnqueue(1, CancellationToken.None, deferSignal: true));
            Assert.True(queue.TryEnqueue(2, CancellationToken.None, deferSignal: true));
            queue.FlushSignals(2);

            await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await secondCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            releaseFirst.Set();
        }
    }

    [Fact]
    public async Task ChannelDispatchQueue_ConcurrentEnqueueAndLastWorkerExit_NeverLosesWakeup()
    {
        const int producers = 4;
        const int itemsPerProducer = 2500;
        const int totalItems = producers * itemsPerProducer;
        var completed = 0;
        var allCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "missed-wakeup-stress",
            new AuditRuntimeFailureReporter(),
            CancellationToken.None,
            CancellationToken.None,
            async (item, _) =>
            {
                var mode = item & 3;
                if (mode == 1)
                    Thread.SpinWait(50);
                else if (mode == 2)
                    await Task.Yield();
                if (Interlocked.Increment(ref completed) == totalItems)
                    allCompleted.TrySetResult();
            },
            _ => Assert.Fail("Unexpected rejection during live enqueue."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        var producerTasks = Enumerable
            .Range(0, producers)
            .Select(producer =>
                Task.Run(() =>
                {
                    for (var i = 0; i < itemsPerProducer; i++)
                    {
                        var item = producer * itemsPerProducer + i;
                        Assert.True(
                            queue.TryEnqueue(item, CancellationToken.None, deferSignal: true)
                        );
                        if ((i & 3) == 3 || i == itemsPerProducer - 1)
                            queue.FlushSignals((i & 3) + 1);
                    }
                })
            )
            .ToArray();

        await Task.WhenAll(producerTasks).WaitAsync(TimeSpan.FromSeconds(10));
        await allCompleted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(totalItems, Volatile.Read(ref completed));
    }

    [Fact]
    public async Task DispatchQueue_ReturnsEachPermitExactlyOnceOnNormalErrorRejectAndShutdown()
    {
        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );
        var heldStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var normalDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var errorDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var rejected = 0;
        var queue = new ZLinkChannelApplicationDispatchQueue<(
            int Kind,
            ZLinkApplicationJobQueueLease Lease
        )>(
            "permit-outcomes",
            new AuditRuntimeFailureReporter(),
            CancellationToken.None,
            CancellationToken.None,
            async (work, _) =>
            {
                using var invocation = ZLinkApplicationJobQueueInvocation.Enter(work.Lease);
                ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
                // Releasing again inside the handler or on disposal must be a no-op.
                work.Lease.Dispose();
                switch (work.Kind)
                {
                    case 0:
                        normalDone.TrySetResult();
                        break;
                    case 1:
                        errorDone.TrySetResult();
                        throw new InvalidOperationException("handler error");
                    case 2:
                        heldStarted.TrySetResult();
                        await releaseHeld.Task.ConfigureAwait(false);
                        break;
                }
            },
            work =>
            {
                Interlocked.Increment(ref rejected);
                work.Lease.Dispose();
                work.Lease.Dispose();
            },
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        var reservation = await jobQueue.AcquireBatchAsync(
            5,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var leases = new List<ZLinkApplicationJobQueueLease>(4);
        for (var i = 0; i < 4; i++)
            leases.Add(reservation.Claim(0)!);
        // Returns the 5th unclaimed reserved permit.
        reservation.Dispose();

        // Transition all 4 reserved permits to queued before any enqueue or signal.
        jobQueue.MarkQueuedBatch(leases, static lease => lease);

        Assert.True(queue.TryEnqueue((0, leases[0]), CancellationToken.None, deferSignal: true));
        Assert.True(queue.TryEnqueue((1, leases[1]), CancellationToken.None, deferSignal: true));
        Assert.True(queue.TryEnqueue((2, leases[2]), CancellationToken.None, deferSignal: true));
        queue.FlushSignals(3);

        await normalDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await errorDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await heldStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var disposeTask = queue.DisposeAsync().AsTask();
        // Enqueue after stop must reject and return the permit once.
        Assert.False(queue.TryEnqueue((0, leases[3]), CancellationToken.None));
        Assert.Equal(1, Volatile.Read(ref rejected));

        releaseHeld.TrySetResult();
        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));

        var status = jobQueue.GetStatus();
        Assert.Equal(0UL, status.PermitsInUse);
        Assert.Equal(0UL, status.ReservedSupplyPermits);
        Assert.Equal(0UL, status.QueuedApplicationJobs);
    }

    [Fact]
    public async Task ClientServer_ExceptionDuringBatchFlush_ReportsErrorReturnsPermitsAndKeepsReceiving()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var endpoint = $"inproc://flush-err-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        using var dealer = context.CreateDealerSocket();
        dealer.SetRoutingId(RoutingId.From(Guid.NewGuid()));
        dealer.Connect(endpoint);
        using var dealerPoller = Systems.Zlink.Zlink.CreatePoller();
        dealerPoller.Add(dealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);

        var errorSink = new AuditRuntimeFailureReporter();
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("flush-err-server"),
            1,
            "plaintext",
            100,
            endpoint
        );

        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options
                .AddClientServerChannel("work")
                .Server()
                .AddRequestHandler<SyncBlockingRequestHandler, BlockRequest, BlockReply>();
        });
        services.AddSingleton(new SyncBlockProbe());
        await using var provider = services.BuildServiceProvider();
        var registration = provider.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var handlerRegistry = provider.GetRequiredService<ZLinkHandlerRegistry>();
        var handlerDispatcher = provider.GetRequiredService<ZLinkHandlerDispatcher>();
        var dispatchErrors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance
        );
        var commandPipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            handlerRegistry,
            handlerDispatcher,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            dispatchErrors,
            registration.Codecs
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            handlerRegistry,
            handlerDispatcher,
            static _ => new HashSet<string>(StringComparer.Ordinal),
            registration.Codecs,
            dispatchErrors
        );

        var flowFailure = new InvalidOperationException("flow trace boom");
        var flowChecks = 0;
        var dispatcher = new ZLinkClientServerDispatcher(
            commandPipeline,
            requestPipeline,
            registration.Codecs,
            () =>
            {
                // Call 1: batch FlowCaptureEnabled, 2: ReadHeader, 3-4: TraceReceived,
                // 5: TraceAdmitted inside FlushClientServerBatch.
                if (Interlocked.Increment(ref flowChecks) == 5)
                    throw flowFailure;
                return true;
            },
            dispatchErrors
        );
        var jobQueue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                16,
                1
            )
        );
        using var stop = new CancellationTokenSource();
        var replyGate = new ZLinkChannelReplyGate();
        var receiveLoop = new ZLinkChannelReceiveLoop(null!, dispatcher);
        var loopTask = receiveLoop
            .RunClientServerLoop(
                "work",
                router,
                identity,
                jobQueue,
                errorSink,
                replyGate,
                stop.Token,
                CancellationToken.None
            )
            .AsTask();
        try
        {
            await SendChannelRequestAsync(dealer, "corr-1", new BlockRequest(1, Hold: false));
            var failureDeadline = DateTime.UtcNow.AddSeconds(5);
            while (errorSink.Failures.IsEmpty && DateTime.UtcNow < failureDeadline)
                await Task.Delay(5);
            Assert.Contains(flowFailure, errorSink.Failures);

            // The server receive loop must remain alive after the flush exception
            // and reply to the next request on the same channel.
            var replyParts = await SendChannelRequestWithReplyAsync(
                dealer,
                dealerPoller,
                "corr-2",
                new BlockRequest(2, Hold: false),
                TimeSpan.FromSeconds(5)
            );
            try
            {
                var view = ZLinkEnvelopeCodec.DecodeChannelRecord(replyParts);
                var header = ZLinkEnvelopeCodec.DecodeHeader(view, validateFlow: false);
                Assert.Equal(ZLinkMessageKind.Response, header.Kind);
                Assert.Equal("corr-2", header.CorrelationId);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(replyParts);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await loopTask.WaitAsync(TimeSpan.FromSeconds(5));
        }

        // No reply may use the router once the loop that owns it has returned.
        Assert.False(replyGate.TryInvoke(static () => { }));
        var status = jobQueue.GetStatus();
        Assert.Equal(0UL, status.PermitsInUse);
        Assert.Equal(0UL, status.ReservedSupplyPermits);
        Assert.Equal(0UL, status.QueuedApplicationJobs);
    }

    private static async Task SendChannelRequestAsync(
        IDealerSocket dealer,
        string correlationId,
        BlockRequest body
    )
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "work",
            nameof(BlockRequest),
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationId,
            null,
            null,
            null,
            null
        );
        var encoded = ZLinkEnvelopeCodec.EncodeChannelRecord(
            header,
            body,
            typeof(BlockRequest),
            null
        );
        try
        {
            await dealer.Send().Message(encoded[0]).Async().EnsureAcceptedAsync();
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(encoded);
        }
    }

    private static async Task<IReadOnlyList<Message>> SendChannelRequestWithReplyAsync(
        IDealerSocket dealer,
        IPoller poller,
        string correlationId,
        BlockRequest body,
        TimeSpan timeout
    )
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "work",
            nameof(BlockRequest),
            ZLinkEnvelopeCodec.DefaultContentType,
            correlationId,
            null,
            null,
            null,
            null
        );
        var encoded = ZLinkEnvelopeCodec.EncodeChannelRecord(
            header,
            body,
            typeof(BlockRequest),
            null
        );
        try
        {
            var replyTask = dealer.Request().Message(encoded[0]).Timeout(timeout).Async().Reply;
            var events = new PollEvent[4];
            var deadline = DateTime.UtcNow + timeout;
            while (!replyTask.IsCompleted)
            {
                var count = poller.Wait(events, TimeSpan.FromMilliseconds(5));
                for (var i = 0; i < count; i++)
                {
                    if ((events[i].Revents & PollEventFlags.PollIn) != 0)
                    {
                        using var extra = Received.Create();
                        while (dealer.Recv(extra, RecvFlags.DontWait))
                            extra.Dispose();
                    }
                }
                if (DateTime.UtcNow >= deadline)
                    throw new TimeoutException(
                        "Did not receive ClientServer reply after flush exception."
                    );
                if (count == 0)
                    await Task.Yield();
            }
            return await replyTask;
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(encoded);
        }
    }

    private sealed record BlockRequest(int Id, bool Hold);

    private sealed record BlockReply(int Id);

    private sealed class SyncBlockProbe
    {
        private readonly ManualResetEventSlim _release = new(false);

        public TaskCompletionSource BlockedEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Wait()
        {
            BlockedEntered.TrySetResult();
            Assert.True(_release.Wait(TimeSpan.FromSeconds(5)));
        }

        public void Release() => _release.Set();
    }

    private sealed class SyncBlockingRequestHandler(SyncBlockProbe probe)
        : IZLinkRequestHandler<BlockRequest, BlockReply>
    {
        public ValueTask<BlockReply> HandleAsync(
            BlockRequest request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            if (request.Hold)
                probe.Wait();
            return ValueTask.FromResult(new BlockReply(request.Id));
        }
    }
}
