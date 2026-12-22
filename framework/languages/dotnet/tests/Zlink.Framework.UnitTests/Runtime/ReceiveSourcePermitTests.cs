using System.Runtime.CompilerServices;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

// The queue hands a grant to a receive source; the source takes it exactly once
// or refuses it. Tests force the order with the queue's lane instead of time.
public sealed class ReceiveSourcePermitTests
{
    private const int Maximum = ZLinkReceiveBatchBudget.MaximumRecords;
    private const int RaceRounds = 1000;

    [Fact]
    public async Task Grant_GoesToTheOldestSourceAndThenToTheTaskWaiter()
    {
        using var queue = CreateQueue(2);
        var held = Acquire(queue);
        var other = Acquire(queue);
        await using var first = ZLinkProcessExecutionPool.CreateReceiveSource();
        await using var second = ZLinkProcessExecutionPool.CreateReceiveSource();
        Assert.False(Take(first, queue, out _));
        Assert.False(Take(second, queue, out _));
        var task = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        Assert.Equal(3UL, queue.GetStatus().CapacityWaiters);

        held.Dispose();
        Assert.False(first.AwaitsPermit);
        Assert.True(second.AwaitsPermit);
        // A second free permit goes to the next waiter, not to the granted source.
        other.Dispose();
        Assert.False(second.AwaitsPermit);
        Assert.True(Take(first, queue, out var firstBudget, readable: false));
        Assert.Equal(1, firstBudget.Count);
        Assert.False(task.IsCompleted);

        firstBudget.Dispose();
        using var lease = await task.WaitAsync(TestTimeouts.Hang);
        Assert.True(Take(second, queue, out var secondBudget, readable: false));
        secondBudget.Dispose();
        lease.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public async Task Grant_IsToppedUpToTheRotationLimitWhenTheSourceResumes()
    {
        const int capacity = Maximum + 16;
        using var queue = CreateQueue(capacity);
        var held = Enumerable.Range(0, capacity).Select(_ => Acquire(queue)).ToArray();
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        Assert.False(Take(source, queue, out _));
        // The first release grants the one permit that is free at that moment.
        held[0].Dispose();
        Assert.False(source.AwaitsPermit);
        foreach (var lease in held)
            lease.Dispose();
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);

        Assert.True(Take(source, queue, out var budget, readable: false));
        Assert.Equal(Maximum, budget.Count);
        // One claimed record keeps its permit; every unclaimed permit returns.
        var claimed = budget.Claim()!;
        budget.Dispose();
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        claimed.Dispose();
        AssertIdle(queue);
        // Without readiness a source that waits for nothing takes no budget.
        Assert.False(Take(source, queue, out _, readable: false));
        AssertIdle(queue);
    }

    [Fact]
    public async Task ClosedSource_RefusesTheGrantAndTheNextWaiterReceivesIt()
    {
        using var queue = CreateQueue(1);
        var held = Acquire(queue);
        var closed = ZLinkProcessExecutionPool.CreateReceiveSource();
        await using var next = ZLinkProcessExecutionPool.CreateReceiveSource();
        Assert.False(Take(closed, queue, out _));
        Assert.False(Take(next, queue, out _));
        await closed.DisposeAsync();

        held.Dispose();
        Assert.False(next.AwaitsPermit);
        Assert.True(Take(next, queue, out var budget, readable: false));
        Assert.Equal(1, budget.Count);
        budget.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public async Task ClosingSource_ReturnsTheGrantItReceivedButDidNotTake()
    {
        using var queue = CreateQueue(1);
        var held = Acquire(queue);
        var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        Assert.False(Take(source, queue, out _));
        held.Dispose();
        Assert.Equal(1UL, queue.GetStatus().ReservedSupplyPermits);
        await source.DisposeAsync();
        AssertIdle(queue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CancellationAndGrant_InLaneOrderSettleTheWaitOnce(bool cancelFirst)
    {
        using var queue = CreateQueue(1);
        var held = Acquire(queue);
        using var stop = new CancellationTokenSource();
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        Assert.False(Take(source, queue, out _, token: stop.Token));

        // Both turns wait behind the occupied lane in the chosen order.
        var lane = QueueLane(queue);
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var occupying = StartThread(() =>
            lane.RunAsync(() =>
                {
                    entered.Set();
                    release.Wait();
                    return true;
                })
                .AsTask()
                .GetAwaiter()
                .GetResult()
        );
        entered.Wait();
        Action[] turns = cancelFirst ? [stop.Cancel, held.Dispose] : [held.Dispose, stop.Cancel];
        var threads = new List<Thread>();
        foreach (var turn in turns)
        {
            threads.Add(StartThread(turn));
            var queued = threads.Count;
            WaitUntil(() => lane.QueuedWorkCount == queued);
        }
        release.Set();
        occupying.Join();
        threads.ForEach(static thread => thread.Join());
        WaitUntil(() => !source.AwaitsPermit);

        // The grant that won stays with the source; the one that lost never left.
        WaitUntil(() => queue.GetStatus().PermitsInUse == (cancelFirst ? 0UL : 1UL));
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        if (cancelFirst)
            Assert.Throws<OperationCanceledException>(() =>
                Take(source, queue, out _, readable: false, token: stop.Token)
            );
        else
        {
            Assert.True(Take(source, queue, out var budget, readable: false, token: stop.Token));
            budget.Dispose();
        }
        AssertIdle(queue);
    }

    // A closed queue never grants again, so the source waits until its owner stops it.
    [Theory]
    [InlineData("waiting")]
    [InlineData("granted")]
    [InlineData("idle")]
    public async Task QueueClose_LeavesTheSourceWaitingWithoutAPermit(string before)
    {
        var queue = CreateQueue(1);
        var held = Acquire(queue);
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        if (before != "idle")
            Assert.False(Take(source, queue, out _));
        if (before == "granted")
        {
            held.Dispose();
            Assert.Equal(1UL, queue.GetStatus().ReservedSupplyPermits);
        }
        queue.Dispose();
        for (var turn = 0; turn < 2; turn++)
        {
            Assert.False(Take(source, queue, out var budget));
            Assert.Equal(0, budget.Count);
            Assert.True(source.AwaitsPermit);
        }
        held.Dispose();
        AssertIdle(queue);
    }

    [Fact]
    public async Task StoppedSource_ReturnsAndRefusesGrantsBeforeItCloses()
    {
        using var queue = CreateQueue(1);
        var held = Acquire(queue);
        using var stop = new CancellationTokenSource();
        await using var granted = ZLinkProcessExecutionPool.CreateReceiveSource();
        await using var waiting = ZLinkProcessExecutionPool.CreateReceiveSource();
        granted.SetCancellationToken(stop.Token);
        waiting.SetCancellationToken(stop.Token);
        Assert.False(Take(granted, queue, out _));
        // This wait is not cancelled in the queue, so its grant reaches the source.
        Assert.False(Take(waiting, queue, out _));
        held.Dispose();
        Assert.Equal(1UL, queue.GetStatus().ReservedSupplyPermits);

        stop.Cancel();
        AssertIdle(queue);
    }

    [Fact]
    public async Task ReleaseOnTheQueueLane_GrantsAfterThatTurn()
    {
        var clock = new LaneClock();
        using var queue = CreateQueue(1, clock);
        var held = Acquire(queue);
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        var receive = Task.Run(async () =>
        {
            await source.ResumeAsync();
            var receiveThread = Environment.CurrentManagedThreadId;
            var budget = default(ZLinkApplicationJobQueueReservation);
            var readable = true;
            while (!Take(source, queue, out budget, readable))
            {
                readable = false;
                await source.WaitAsync([], Timeout.InfiniteTimeSpan).ConfigureAwait(false);
            }
            var resumed = Environment.CurrentManagedThreadId;
            var count = budget.Count;
            budget.Dispose();
            return (receiveThread, resumed, count);
        });
        WaitUntil(() => source.AwaitsPermit);

        var grantedInTurn = true;
        clock.OnNextTurn(() =>
        {
            Assert.True(QueueLane(queue).IsOnLane);
            held.Dispose();
            grantedInTurn = !source.AwaitsPermit;
        });
        queue.GetStatus();
        Assert.False(grantedInTurn);
        var (thread, resumedThread, count) = await receive.WaitAsync(TestTimeouts.Hang);
        Assert.Equal(thread, resumedThread);
        Assert.Equal(1, count);
        AssertIdle(queue);
    }

    [Fact]
    public async Task PermitWait_KeepsCompletionsOfTheSameSocket()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ReceiveSourcePermitTests),
                nameof(PermitWait_KeepsCompletionsOfTheSameSocket)
            )
        )
            return;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();
        var endpoint = $"inproc://permit-completion-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using var queue = CreateQueue(1);
        using var held = Acquire(queue);
        var poller = new TestUnderlyingSocketPoller();
        await using var source = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        source.Add(dealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);
        await source.WaitRegisteredAsync();
        Assert.False(Take(source, queue, out _));
        var ordinary = 0;
        using var stop = new CancellationTokenSource();
        source.SetCancellationToken(stop.Token);
        var turns = Task.Run(async () =>
        {
            var events = new ZLinkProcessExecutionPool.ReceiveEvent[1];
            while (!stop.IsCancellationRequested)
                if (
                    await source.WaitAsync(events, Timeout.InfiniteTimeSpan) != 0
                    && (events[0].Revents & PollEventFlags.PollIn) != 0
                )
                    Interlocked.Increment(ref ordinary);
        });
        WaitUntil(() => Volatile.Read(ref source.Continuation) is not null);

        // The second reply proves that the receive role polled with the wait's interest.
        RoutingId peer = default!;
        for (var round = 0; round < 2; round++)
        {
            using var body = Message.From("ping");
            var reply = dealer.Request().Message(body).Timeout(TestTimeouts.Hang).Async().Reply;
            using var request = Received.Create();
            Assert.True(router.Recv(request));
            peer = request.RoutingId!.Value;
            using var pong = Message.From("pong");
            router.Reply(peer, request.ReplyToken!).Message(pong).Submit();
            foreach (var part in await reply.WaitAsync(TestTimeouts.Hang))
                part.Dispose();
        }
        Assert.True(source.AwaitsPermit);
        Assert.Equal(PollEventFlags.PollCompletion, poller.LastSocketInterest);

        // Reading the record here proves that it had arrived while the source slept.
        using var data = Message.From("data");
        router.Send(peer).Message(data).Submit();
        using var received = Received.Create();
        WaitUntil(() => dealer.Recv(received, RecvFlags.DontWait));
        Assert.Equal(0, Volatile.Read(ref ordinary));

        held.Dispose();
        WaitUntil(() => !source.AwaitsPermit);
        Assert.True(Take(source, queue, out var budget, readable: false));
        budget.Dispose();
        AssertIdle(queue);
        using var next = Message.From("next");
        router.Send(peer).Message(next).Submit();
        WaitUntil(() => Volatile.Read(ref ordinary) != 0);
        stop.Cancel();
        await turns.WaitAsync(TestTimeouts.Hang);
    }

    // Two threads start the grant and the other end of the wait together. Whatever
    // order they take, no permit and no waiter remains.
    [Theory]
    [InlineData("close")]
    [InlineData("cancel")]
    [InlineData("queue-close")]
    public async Task RacingGrant_LeavesNoPermitAndNoWaiter(string rival)
    {
        await using var keepAlive = ZLinkProcessExecutionPool.CreateReceiveSource();
        for (var round = 0; round < RaceRounds; round++)
        {
            using var queue = CreateQueue(1);
            var held = Acquire(queue);
            using var stop = new CancellationTokenSource();
            var source = ZLinkProcessExecutionPool.CreateReceiveSource();
            source.SetCancellationToken(stop.Token);
            using var start = new Barrier(3);
            var granting = Task.Run(() =>
            {
                start.SignalAndWait();
                held.Dispose();
            });
            var ending = Task.Run(async () =>
            {
                start.SignalAndWait();
                if (rival == "close")
                    await source.DisposeAsync();
                else if (rival == "cancel")
                    stop.Cancel();
                else
                    queue.Dispose();
            });
            // The registration of the wait races with both.
            start.SignalAndWait();
            try
            {
                if (Take(source, queue, out var budget, token: stop.Token))
                    budget.Dispose();
            }
            catch (OperationCanceledException) { }
            await Task.WhenAll(granting, ending).WaitAsync(TestTimeouts.Hang);
            await source.DisposeAsync().AsTask().WaitAsync(TestTimeouts.Hang);
            // A grant refused by the closed source returns on the releasing thread.
            WaitUntil(() => queue.GetStatus() is { PermitsInUse: 0, CapacityWaiters: 0 });
        }
    }

    private static bool Take(
        ZLinkProcessExecutionPool.ReceiveSource source,
        ZLinkApplicationJobQueue queue,
        out ZLinkApplicationJobQueueReservation budget,
        bool readable = true,
        CancellationToken token = default
    ) => source.TryTakeBudget(readable, queue, Maximum, token, out budget);

    private static ZLinkApplicationJobQueue CreateQueue(
        ulong capacity,
        TimeProvider? clock = null
    ) => new(new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity), clock);

    private static ZLinkApplicationJobQueueLease Acquire(ZLinkApplicationJobQueue queue)
    {
        return queue.Reserve(1).Claim()!;
    }

    private static void AssertIdle(ZLinkApplicationJobQueue queue)
    {
        var status = queue.GetStatus();
        Assert.Equal(0UL, status.PermitsInUse);
        Assert.Equal(0UL, status.CapacityWaiters);
    }

    private static Thread StartThread(Action work)
    {
        var thread = new Thread(() => work()) { IsBackground = true };
        thread.Start();
        return thread;
    }

    private static void WaitUntil(Func<bool> condition) =>
        Assert.True(SpinWait.SpinUntil(condition, TestTimeouts.Hang));

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    private static extern ref ZLinkStateLane QueueLane(ZLinkApplicationJobQueue queue);
}
