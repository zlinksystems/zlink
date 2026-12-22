using System.Diagnostics;
using System.Runtime.CompilerServices;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;

namespace Zlink.Framework.UnitTests.Runtime;

// A permit return is a request in the queue's lane order. It never moves the handler
// off its worker, and the thread that drains the lane runs what the returns left behind.
// Tests force the order by occupying the lane, not with time.
public sealed class HandlerStartReleaseTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private const int RaceRounds = 1000;

    [Fact]
    public void HandlerStart_ContendedRelease_StaysOnWorker()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var start = new HandlerStart(Queued(queue));
        var hold = new LaneHold(queue, clock);
        Join(StartThread(start.Run));
        var startedWhileTheLaneWasHeld = start.HandlerThread != 0;
        hold.Free();
        start.Complete();

        Assert.True(startedWhileTheLaneWasHeld, "The handler waited for the release turn.");
        Assert.Equal(start.WorkerThread, start.HandlerThread);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public void HandlerStart_ContendedRelease_IsSeenByLaterAcquisitionAndStatus()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var start = new HandlerStart(Queued(queue));
        var hold = new LaneHold(queue, clock);
        Join(StartThread(start.Run));

        ZLinkApplicationJobQueueLease? acquired = null;
        ulong permitsInUse = ulong.MaxValue;
        var status = StartThread(() => permitsInUse = queue.GetStatus().PermitsInUse);
        WaitUntil(() => QueueLane(queue).QueuedWorkCount == 2);
        // Its own turn already finds the permit, so it never waits.
        var acquiring = StartThread(() => acquired = Queued(queue));
        WaitUntil(() => QueueLane(queue).QueuedWorkCount == 3);
        hold.Free();
        Join(status);
        Join(acquiring);
        start.Complete();

        Assert.Equal(0UL, permitsInUse);
        Assert.NotNull(acquired);
        acquired.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public void LaneOwner_ReturnsAPostedPermitBeforeItsOwnHandlerStarts()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(2, clock);
        var posted = new HandlerStart(Queued(queue));
        var owned = new HandlerStart(Queued(queue));
        var returnedBeforeHandler = false;
        using var handlerEntered = new ManualResetEventSlim();
        using var finishHandler = new ManualResetEventSlim();
        owned.Body = () =>
        {
            returnedBeforeHandler = posted.Lease.IsReleased;
            handlerEntered.Set();
            Assert.True(finishHandler.Wait(TestTimeouts.Hang));
        };

        // The first worker owns the lane inside its own release turn, which resumes the
        // queue and reads the clock. The second worker's return queues behind it.
        using var turnEntered = new ManualResetEventSlim();
        using var finishTurn = new ManualResetEventSlim();
        clock.OnNextTurn(() =>
        {
            turnEntered.Set();
            Assert.True(finishTurn.Wait(TestTimeouts.Hang));
        });
        var owner = StartThread(owned.Run);
        Assert.True(turnEntered.Wait(TestTimeouts.Hang));
        Join(StartThread(posted.Run));
        Assert.False(posted.Lease.IsReleased);
        finishTurn.Set();

        Assert.True(handlerEntered.Wait(TestTimeouts.Hang));
        // The first handler is still running here.
        Assert.True(returnedBeforeHandler);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        finishHandler.Set();
        Join(owner);
        posted.Complete();
        Assert.Equal(owned.WorkerThread, owned.HandlerThread);
    }

    [Fact]
    public void RacingHandlerStarts_StayOnTheirWorkersAndReturnEveryPermit()
    {
        using var queue = CreateQueue(2, new LaneClock());
        HandlerStart? first = null;
        HandlerStart? second = null;
        Race(
            () =>
            {
                first = new HandlerStart(Queued(queue));
                second = new HandlerStart(Queued(queue));
            },
            [() => first!.Run(), () => second!.Run()],
            () =>
            {
                Assert.True(first!.Pending.IsCompletedSuccessfully);
                Assert.True(second!.Pending.IsCompletedSuccessfully);
                Assert.Equal(first.WorkerThread, first.HandlerThread);
                Assert.Equal(second.WorkerThread, second.HandlerThread);
                AssertIdle(queue);
            }
        );
    }

    [Fact]
    public void ContendedRelease_GrantIsDeliveredByTheThreadThatLeavesTheLane()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var held = Queued(queue);
        var receiver = Receiver.Join(queue);
        var hold = new LaneHold(queue, clock);
        Join(StartThread(held.Dispose));
        Assert.Equal(0, receiver.Outcomes);
        hold.Free();

        WaitUntil(() => receiver.Outcomes == 1);
        Assert.Equal(hold.ThreadId, receiver.OutcomeThread);
        Assert.False(receiver.OutcomeOnLane);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        receiver.Grant.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public void RacingReleases_GrantEachWaiterOnceBeforeBothReturn()
    {
        using var queue = CreateQueue(2, new LaneClock());
        ZLinkApplicationJobQueueLease[] held = [];
        Receiver[] receivers = [];
        Race(
            () =>
            {
                held = [Queued(queue), Queued(queue)];
                receivers = [Receiver.Join(queue), Receiver.Join(queue)];
            },
            [() => held[0].Dispose(), () => held[1].Dispose()],
            () =>
            {
                foreach (var receiver in receivers)
                {
                    Assert.Equal(1, receiver.Outcomes);
                    Assert.False(receiver.OutcomeOnLane);
                    Assert.Equal(1, receiver.Grant.Count);
                }
                Assert.Equal(2UL, queue.GetStatus().PermitsInUse);
                foreach (var receiver in receivers)
                    receiver.Grant.Dispose();
                AssertIdle(queue);
            }
        );
    }

    [Fact]
    public async Task ContendedReleases_ApplyPressureOutsideTheLaneInTransitionOrder()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var held = Queued(queue);
        var applied = new List<ReceiveFlowState>();
        var onLane = false;
        await using var registration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                onLane |= QueueLane(queue).IsOnLane;
                lock (applied)
                    applied.Add(state);
            }
        );
        var hold = new LaneHold(queue, clock);
        Join(StartThread(held.Dispose));
        ZLinkApplicationJobQueueLease? next = null;
        var acquiring = StartThread(() => next = Queued(queue));
        // The return and the next acquisition change the pressure twice behind one turn.
        WaitUntil(() => QueueLane(queue).QueuedWorkCount == 2);
        hold.Free();
        Join(acquiring);

        lock (applied)
            Assert.Equal(
                [ReceiveFlowState.Paused, ReceiveFlowState.Running, ReceiveFlowState.Paused],
                applied
            );
        Assert.False(onLane);
        next!.Dispose();
        lock (applied)
            Assert.Equal(ReceiveFlowState.Running, applied[^1]);
        AssertIdle(queue);
    }

    [Fact]
    public void ReleaseInsideALaneTurn_LeavesItsGrantToTheCallThatOwnsTheTurn()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var held = Queued(queue);
        var receiver = Receiver.Join(queue);
        var insideTurn = (OnLane: false, Released: true, Outcomes: -1);
        clock.OnNextTurn(() =>
        {
            held.Dispose();
            insideTurn = (QueueLane(queue).IsOnLane, held.IsReleased, receiver.Outcomes);
        });
        queue.GetStatus();

        Assert.Equal((true, false, 0), insideTurn);
        Assert.Equal(1, receiver.Outcomes);
        Assert.Equal(Environment.CurrentManagedThreadId, receiver.OutcomeThread);
        Assert.False(receiver.OutcomeOnLane);
        receiver.Grant.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public async Task ReturnFromAGrantingTurn_KeepsTheEarlierGrantOffTheLane()
    {
        using var queue = CreateQueue(2, new LaneClock());
        await using var destination = new ZLinkStateLane();
        using var ended = new CancellationTokenSource();
        ended.Cancel();
        var held = queue.Reserve(2);
        var receiver = Receiver.Join(queue);
        // The grant of this waiter returns its lease inside the turn that made both grants.
        var local = queue.AcquireAndPostAsync(
            CancellationToken.None,
            destination,
            static _ => { },
            ZLinkApplicationJobOrigin.Local,
            ended.Token
        );
        held.Dispose();

        Assert.Equal(1, receiver.Outcomes);
        Assert.False(receiver.OutcomeOnLane);
        await local.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        receiver.Grant.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public void ContendedBatchMark_KeepsTheRecordsOfTheReusedList()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(2, clock);
        var batch = new List<ZLinkApplicationJobQueueLease>
        {
            queue.Reserve(1).Claim()!,
            queue.Reserve(1).Claim()!,
        };
        var leases = batch.ToArray();
        var hold = new LaneHold(queue, clock);
        Join(
            StartThread(() =>
            {
                queue.MarkQueuedBatch(batch);
                batch.Clear();
            })
        );
        hold.Free();

        Assert.Equal(2UL, queue.GetStatus().QueuedApplicationJobs);
        foreach (var lease in leases)
            lease.Dispose();
        AssertIdle(queue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void FollowUpsCreatedByFollowUps_AllRunAtTheSameDepth(bool refuse)
    {
        const int waiters = 200;
        using var queue = CreateQueue(1, new LaneClock());
        var held = Queued(queue);
        var depths = new List<int>();
        for (var index = 0; index < waiters; index++)
            Receiver.Join(
                queue,
                grant =>
                {
                    depths.Add(new StackTrace().FrameCount);
                    if (!refuse)
                        grant.Dispose();
                    return !refuse;
                }
            );
        held.Dispose();

        Assert.Equal(waiters, depths.Count);
        Assert.All(depths, depth => Assert.Equal(depths[0], depth));
        AssertIdle(queue);
    }

    [Fact]
    public void FailingFollowUp_StopsNeitherTheOthersNorTheCaller()
    {
        using var queue = CreateQueue(2, new LaneClock());
        var held = queue.Reserve(2);
        ZLinkApplicationJobQueueReservation kept = default;
        Receiver.Join(
            queue,
            grant =>
            {
                kept = grant;
                throw new InvalidOperationException("receiver failure");
            }
        );
        var second = Receiver.Join(queue);
        held.Dispose();

        Assert.Equal(1, second.Outcomes);
        kept.Dispose();
        second.Grant.Dispose();
        AssertIdle(queue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CloseAndContendedRelease_InLaneOrderStartTheHandlerAndEndTheWaitOnce(
        bool closeFirst
    )
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var start = new HandlerStart(Queued(queue));
        var receiver = Receiver.Join(queue);
        var hold = new LaneHold(queue, clock);
        Action[] turns = closeFirst ? [queue.Dispose, start.Run] : [start.Run, queue.Dispose];
        var threads = new List<Task>();
        foreach (var turn in turns)
        {
            threads.Add(StartThread(turn));
            var queued = threads.Count;
            WaitUntil(() => QueueLane(queue).QueuedWorkCount == queued);
        }
        WaitUntil(() => start.Returned);
        var startedWhileTheLaneWasHeld = start.HandlerThread != 0;
        hold.Free();
        threads.ForEach(Join);
        start.Complete();

        Assert.True(startedWhileTheLaneWasHeld, "The handler waited for the release turn.");
        Assert.Equal(1, receiver.Outcomes);
        Assert.Equal(closeFirst, receiver.EndReason is ObjectDisposedException);
        Assert.Equal(closeFirst ? 0 : 1, receiver.Grant.Count);
        receiver.Grant.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public void RacingCloseAndHandlerStart_LeaveNoPermitAndEndTheWaitOnce()
    {
        ZLinkApplicationJobQueue? queue = null;
        HandlerStart? start = null;
        Receiver? receiver = null;
        Race(
            () =>
            {
                queue = CreateQueue(1, new LaneClock());
                start = new HandlerStart(Queued(queue));
                receiver = Receiver.Join(queue);
            },
            [() => start!.Run(), () => queue!.Dispose()],
            () =>
            {
                Assert.True(start!.Pending.IsCompletedSuccessfully);
                Assert.Equal(start.WorkerThread, start.HandlerThread);
                Assert.Equal(1, receiver!.Outcomes);
                receiver.Grant.Dispose();
                AssertIdle(queue!);
            }
        );
    }

    [Fact]
    public void ReleaseToAClosedQueue_StartsTheHandlerAndReturnsThePermit()
    {
        var queue = CreateQueue(1, new LaneClock());
        var start = new HandlerStart(Queued(queue));
        queue.Dispose();
        start.Run();

        Assert.True(start.Pending.IsCompletedSuccessfully);
        Assert.Equal(start.WorkerThread, start.HandlerThread);
        AssertIdle(queue);
    }

    [Fact]
    public void SecondReturnOfALease_ChangesNothing()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(2, clock);
        var twice = new HandlerStart(Queued(queue));
        var other = Queued(queue);
        var hold = new LaneHold(queue, clock);
        // Both requests are posted before the lane runs either of them.
        Join(StartThread(twice.Run));
        Join(StartThread(twice.Lease.Dispose));
        Assert.Equal(2, QueueLane(queue).QueuedWorkCount);
        hold.Free();
        twice.Complete();
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);

        twice.Lease.Dispose();
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        other.Dispose();
        AssertIdle(queue);
    }

    // Bytes one uncontended call allocates. Entering the lane without the thread-local
    // turn, or passing the turn's state through a closure, exceeds these limits.
    [Theory]
    [InlineData("handler start", 0)]
    [InlineData("lease", 0)]
    [InlineData("reserved", 0)]
    [InlineData("mark queued", 0)]
    public void UncontendedReturn_AllocatesNothing(string request, long limit)
    {
        const int calls = 1000;
        // Wide enough that no window changes the pressure state.
        using var queue = CreateQueue(4 * calls, new LaneClock());
        var leases = new ZLinkApplicationJobQueueLease[calls];
        using var scope = (ZLinkApplicationJobQueueInvocation.Scope)
            ZLinkApplicationJobQueueInvocation.Enter(Queued(queue));
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        var bytes = PerCallAllocation.MinWindow(
            index =>
            {
                if (request == "handler start")
                {
                    scope.Lease = leases[index];
                    ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
                }
                else if (request == "lease")
                    leases[index].Dispose();
                else if (request == "reserved")
                    queue.ReleaseReserved(1);
                else
                    leases[index].MarkQueued();
            },
            calls,
            beforeWindow: _ =>
            {
                for (var index = 0; index < calls; index++)
                    leases[index] = queue.Reserve(1).Claim()!;
                if (request == "reserved")
                    Assert.Equal(calls, queue.TryReserveBatch(calls));
            },
            afterWindow: _ =>
            {
                foreach (var lease in leases)
                    lease.Dispose();
                AssertIdle(queue);
            }
        );
        output.WriteLine($"{request}: {bytes / (double)calls:F2} B/call");
        Assert.True(bytes <= limit * calls, $"{request}: {bytes / (double)calls:F2} B/call");
    }

    private sealed class HandlerStart(ZLinkApplicationJobQueueLease lease)
    {
        internal ZLinkApplicationJobQueueLease Lease { get; } = lease;
        internal Action? Body { get; set; }
        internal int WorkerThread { get; private set; }
        internal int HandlerThread { get; private set; }
        internal ValueTask<object?> Pending { get; private set; }
        internal bool Returned => Volatile.Read(ref _returned);
        private bool _returned;

        internal void Run()
        {
            WorkerThread = Environment.CurrentManagedThreadId;
            using (ZLinkApplicationJobQueueInvocation.Enter(Lease))
                Pending = ZLinkHandlerInvocationEngine.InvokeAsync(
                    new object(),
                    (_, _, _, _, _, _) =>
                    {
                        HandlerThread = Environment.CurrentManagedThreadId;
                        Body?.Invoke();
                        return default;
                    }
                );
            Volatile.Write(ref _returned, true);
        }

        internal void Complete() => Pending.AsTask().GetAwaiter().GetResult();
    }

    private sealed class Receiver(
        ZLinkStateLane lane,
        Func<ZLinkApplicationJobQueueReservation, bool>? deliver
    ) : IZLinkPermitReceiver
    {
        private int _outcomes;

        internal int Outcomes => Volatile.Read(ref _outcomes);
        internal int OutcomeThread { get; private set; }
        internal bool OutcomeOnLane { get; private set; }
        internal ZLinkApplicationJobQueueReservation Grant { get; private set; }
        internal Exception? EndReason { get; private set; }

        internal static Receiver Join(
            ZLinkApplicationJobQueue queue,
            Func<ZLinkApplicationJobQueueReservation, bool>? deliver = null
        )
        {
            var receiver = new Receiver(QueueLane(queue), deliver);
            var reserved = queue.AcquireOrResume(
                receiver,
                1,
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            );
            Assert.Equal(0, reserved.Count);
            return receiver;
        }

        public bool TryDeliver(ZLinkApplicationJobQueueReservation reservation)
        {
            if (deliver is not null)
                return deliver(reservation);
            Grant = reservation;
            Record();
            return true;
        }

        public void EndWait(Exception reason)
        {
            EndReason = reason;
            Record();
        }

        private void Record()
        {
            OutcomeThread = Environment.CurrentManagedThreadId;
            OutcomeOnLane = lane.IsOnLane;
            Interlocked.Increment(ref _outcomes);
        }
    }

    // Occupies the lane with a status turn of its own thread. The queue must be paused.
    private sealed class LaneHold
    {
        private readonly ManualResetEventSlim _free = new();
        private readonly Task _thread;

        internal int ThreadId { get; private set; }

        internal LaneHold(ZLinkApplicationJobQueue queue, LaneClock clock)
        {
            using var entered = new ManualResetEventSlim();
            clock.OnNextTurn(() =>
            {
                entered.Set();
                Assert.True(_free.Wait(TestTimeouts.Hang));
            });
            _thread = StartThread(() =>
            {
                ThreadId = Environment.CurrentManagedThreadId;
                queue.GetStatus();
            });
            Assert.True(entered.Wait(TestTimeouts.Hang));
        }

        internal void Free()
        {
            _free.Set();
            Join(_thread);
        }
    }

    // Every round starts the contenders together on their own threads and verifies the
    // state after both have returned.
    private static void Race(Action prepare, Action[] contenders, Action verify)
    {
        var gate = new Barrier(contenders.Length + 1);
        Exception? failure = null;
        foreach (var contender in contenders)
            StartThread(() =>
            {
                for (var round = 0; round < RaceRounds; round++)
                {
                    gate.SignalAndWait();
                    try
                    {
                        contender();
                    }
                    catch (Exception error)
                    {
                        Volatile.Write(ref failure, error);
                    }
                    gate.SignalAndWait();
                }
            });
        for (var round = 0; round < RaceRounds; round++)
        {
            prepare();
            Assert.True(gate.SignalAndWait(TestTimeouts.Hang));
            Assert.True(gate.SignalAndWait(TestTimeouts.Hang));
            Assert.Null(Volatile.Read(ref failure));
            verify();
        }
    }

    private static ZLinkApplicationJobQueue CreateQueue(ulong capacity, TimeProvider clock) =>
        new(new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity), clock);

    private static ZLinkApplicationJobQueueLease Queued(ZLinkApplicationJobQueue queue)
    {
        var acquisition = queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.True(acquisition.IsCompletedSuccessfully);
        var lease = acquisition.Result;
        lease.MarkQueued();
        return lease;
    }

    private static void AssertIdle(ZLinkApplicationJobQueue queue)
    {
        var status = queue.GetStatus();
        Assert.Equal(0UL, status.PermitsInUse);
        Assert.Equal(0UL, status.CapacityWaiters);
    }

    // The work runs on its own thread. Its failure reaches Join instead of ending the
    // test process.
    private static Task StartThread(Action work)
    {
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        new Thread(() =>
        {
            try
            {
                work();
                ended.SetResult();
            }
            catch (Exception failure)
            {
                ended.SetException(failure);
            }
        })
        {
            IsBackground = true,
        }.Start();
        return ended.Task;
    }

    private static void Join(Task thread) =>
        thread.WaitAsync(TestTimeouts.Hang).GetAwaiter().GetResult();

    private static void WaitUntil(Func<bool> condition) =>
        Assert.True(SpinWait.SpinUntil(condition, TestTimeouts.Hang));

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    private static extern ref ZLinkStateLane QueueLane(ZLinkApplicationJobQueue queue);
}
