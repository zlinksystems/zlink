using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

// Runs the real receive loops at zero permits. Each test forces the order of
// events and observes sockets only, so it does not depend on how a loop waits.
public sealed class PermitGrantReceiveRoleTests
{
    private const int Processors = 4;

    [Fact]
    public Task PermitGrant_ResumesOnReceiveRole_ClientServer() =>
        RunIsolatedAsync(
            nameof(PermitGrant_ResumesOnReceiveRole_ClientServer),
            () =>
            {
                using var host = new ClientServerHost();
                AssertGrantResumesOnReceiveRole(host.Queue, host.Claims, host.SendEmpty);
            }
        );

    [Fact]
    public Task PermitGrant_ResumesOnReceiveRole_Fanout() =>
        RunIsolatedAsync(
            nameof(PermitGrant_ResumesOnReceiveRole_Fanout),
            () =>
            {
                using var context = Systems.Zlink.Zlink.CreateContext();
                using var publisher = context.CreateXPubSocket();
                using var subscriber = context.CreateSubSocket();
                var endpoint = $"inproc://permit-fanout-{Guid.NewGuid():N}";
                publisher.Bind(endpoint);
                subscriber.SetSubscription(ZLinkFanoutLivenessProtocol.Topic);
                subscriber.Connect(endpoint);
                Assert.True(publisher.ReceiveSubscriptionEvent(new SubscriptionEvent()));
                using var queue = CreateQueue(1);
                using var stop = new CancellationTokenSource();
                var claims = new ClaimLog();
                var receiving = new ZLinkChannelReceiveLoop(null!, null!)
                    .RunFanoutConnectionLoop(
                        "events",
                        subscriber,
                        claims.Record,
                        () => { },
                        queue,
                        null!,
                        stop.Token
                    )
                    .AsTask();
                try
                {
                    AssertGrantResumesOnReceiveRole(queue, claims, SendBeacon);
                }
                finally
                {
                    stop.Cancel();
                    Assert.True(receiving.Wait(TestTimeouts.Hang));
                }

                void SendBeacon()
                {
                    using var beacon = Message.From(ZLinkFanoutLivenessProtocol.Payload);
                    publisher.Publish(ZLinkFanoutLivenessProtocol.Topic).Message(beacon).Submit();
                }
            }
        );

    [Fact]
    public Task PermitGrant_ResumesOnReceiveRole_RouteMesh() =>
        RunIsolatedAsync(
            nameof(PermitGrant_ResumesOnReceiveRole_RouteMesh),
            () =>
            {
                using var inner = Systems.Zlink.Zlink.CreateContext();
                using var queue = CreateQueue(1);
                var claims = new ClaimLog();
                var context = new CapturingRouterContext(
                    inner,
                    router => new ObservedRouter(router, claims)
                );
                var endpoint = $"inproc://permit-mesh-{Guid.NewGuid():N}";
                using var ownerMayWait = new ManualResetEventSlim(true);
                using var ownerHeld = new ManualResetEventSlim();
                var node = new ZLinkManagedMeshNode(
                    context,
                    "permit-mesh",
                    applicationJobQueue: queue,
                    receivePollerFactory: () =>
                        new TestUnderlyingSocketPoller
                        {
                            BeforeWait = () =>
                            {
                                if (!ownerMayWait.IsSet)
                                    ownerHeld.Set();
                                ownerMayWait.Wait();
                            },
                        }
                );
                node.SetRoutingId(RoutingId.From("permit-mesh"));
                node.SetBind(endpoint);
                node.Start();
                using var dealer = inner.CreateDealerSocket();
                dealer.Connect(endpoint);
                try
                {
                    AssertGrantResumesOnReceiveRole(
                        queue,
                        claims,
                        () => SendEmpty(dealer),
                        () =>
                        {
                            // A full host pauses its senders, so the record arrives first
                            // while the receive owner stays outside its poll.
                            ownerMayWait.Reset();
                            node.SignalReceiveOwner();
                            Assert.True(ownerHeld.Wait(TestTimeouts.Hang));
                            SendEmpty(dealer);
                            var held = Acquire(queue);
                            ownerMayWait.Set();
                            return held;
                        }
                    );
                }
                finally
                {
                    Assert.True(node.DisposeAsync().AsTask().Wait(TestTimeouts.Hang));
                }
            }
        );

    [Fact]
    public Task PermitWait_KeepsMonitorEventsAndCompletionInterest() =>
        RunIsolatedAsync(
            nameof(PermitWait_KeepsMonitorEventsAndCompletionInterest),
            () =>
            {
                using var host = new ClientServerHost();
                host.SendEmpty();
                WaitUntil(() => host.Claims.Count == 1 && host.Queue.GetStatus().PermitsInUse == 0);
                var held = Acquire(host.Queue);
                host.SendEmpty();
                WaitUntil(() => host.Queue.GetStatus().CapacityWaiters == 1);

                // A peer connects while the server waits for its permit.
                using var second = host.Connect("second");
                WaitUntil(() => host.ReadyPeers.Contains(RoutingId.From("second")));
                Assert.Equal(1UL, host.Queue.GetStatus().CapacityWaiters);
                Assert.Equal(1, host.Claims.Count);
                Assert.Equal(PollEventFlags.PollCompletion, host.Poller.LastSocketInterest);

                held.Dispose();
                WaitUntil(() => host.Claims.Count == 2);
            }
        );

    [Fact]
    public Task PermitGrant_WithoutAReadableRecordReturnsEveryPermit() =>
        RunIsolatedAsync(
            nameof(PermitGrant_WithoutAReadableRecordReturnsEveryPermit),
            () =>
            {
                using var host = new ClientServerHost(capacity: 8);
                var held = Enumerable.Range(0, 8).Select(_ => Acquire(host.Queue)).ToArray();
                host.SendEmpty();
                WaitUntil(() => host.Queue.GetStatus().CapacityWaiters == 1);

                // The record that started the wait is gone when the grant arrives.
                using (var taken = Received.Create())
                    Assert.True(host.Router.Native.Recv(taken, RecvFlags.DontWait));
                var attempts = host.Router.Attempts;
                foreach (var lease in held)
                    lease.Dispose();
                WaitUntil(() =>
                    host.Router.Attempts > attempts
                    && host.Queue.GetStatus() is { PermitsInUse: 0, CapacityWaiters: 0 }
                );
                Assert.Equal(0, host.Claims.Count);

                // The source reads ordinary data again.
                host.SendEmpty();
                WaitUntil(() => host.Claims.Count == 1);
            }
        );

#if DEBUG
    // The waiter is granted and its token is cancelled between its two queue turns.
    // The second turn must not wait for the running callback, which waits for the lane.
    [Fact]
    public void Registration_OfAGrantedWaiterDoesNotWaitForItsRunningCancellation()
    {
        var queue = CreateQueue(1);
        var held = Acquire(queue);
        ZLinkStateLane? queueLane = null;
        ZLinkStateLane.WorkObserver.Value = (_, lane) => queueLane = lane;
        queue.GetStatus();
        ZLinkStateLane.WorkObserver.Value = null;

        var stop = new CancellationTokenSource();
        var callbackEntered = new ManualResetEventSlim();
        var releaseCallback = new ManualResetEventSlim();
        var cancelling = new Thread(() =>
        {
            ZLinkStateLane.WorkObserver.Value = (_, lane) =>
            {
                if (!ReferenceEquals(lane, queueLane))
                    return;
                callbackEntered.Set();
                releaseCallback.Wait();
            };
            stop.Cancel();
        })
        {
            IsBackground = true,
        };
        ValueTask<ZLinkApplicationJobQueueReservation> pending = default;
        var acquired = new ManualResetEventSlim();
        var acquiring = new Thread(() =>
        {
            var entries = 0;
            ZLinkStateLane.WorkObserver.Value = (_, lane) =>
            {
                if (!ReferenceEquals(lane, queueLane) || ++entries != 2)
                    return;
                var releasing = new Thread(held.Dispose) { IsBackground = true };
                using (ExecutionContext.SuppressFlow())
                    releasing.Start();
                releasing.Join();
                cancelling.Start();
                callbackEntered.Wait();
            };
            pending = queue.AcquireBatchAsync(1, stop.Token, ZLinkApplicationJobOrigin.Remote);
            acquired.Set();
        })
        {
            IsBackground = true,
        };
        acquiring.Start();

        var completed = acquired.Wait(TestTimeouts.Hang);
        releaseCallback.Set();
        // A failed run leaves the queue lane blocked, so only a completed run reads it.
        Assert.True(completed, "The registration turn waits for the cancellation callback.");
        cancelling.Join();
        var granted = pending.AsTask().GetAwaiter().GetResult();
        Assert.Equal(1, granted.Count);
        granted.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        queue.Dispose();
    }
#endif

    // Claims one record to learn the receive thread, waits for a permit with the
    // next record readable, then grants the permit while every ThreadPool thread
    // is blocked. Only a loop that never needs the ThreadPool claims that record.
    internal static void AssertGrantResumesOnReceiveRole(
        ZLinkApplicationJobQueue queue,
        ClaimLog claims,
        Action send,
        Func<ZLinkApplicationJobQueueLease>? fillAndSend = null
    )
    {
        var first = claims.Count;
        send();
        WaitUntil(() => claims.Count > first && queue.GetStatus().PermitsInUse == 0);
        var receiveThread = claims.LastThread;
        var before = claims.Count;
        ZLinkApplicationJobQueueLease held;
        if (fillAndSend is null)
        {
            held = Acquire(queue);
            send();
        }
        else
            held = fillAndSend();
        WaitUntil(() => queue.GetStatus().CapacityWaiters == 1);
        Assert.Equal(before, claims.Count);

        bool resumed;
        using (new BlockedThreadPool())
        {
            held.Dispose();
            resumed = SpinWait.SpinUntil(() => claims.Count > before, TestTimeouts.Hang);
        }
        Assert.True(resumed, "The grant needs a ThreadPool thread to reach the receive role.");
        Assert.Equal(receiveThread, claims.LastThread);
        Assert.False(claims.LastOnThreadPool);
    }

    internal static async Task RunIsolatedAsync(string test, Action body)
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(PermitGrantReceiveRoleTests),
                test,
                Processors
            )
        )
            return;
        await RunOnOwnThreadAsync(body);
    }

    // The body blocks the ThreadPool, so it cannot run on one of its threads.
    internal static Task RunOnOwnThreadAsync(Action body) =>
        Task.Factory.StartNew(
            body,
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default
        );

    private static ZLinkApplicationJobQueue CreateQueue(ulong capacity) =>
        new(new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity));

    private static ZLinkApplicationJobQueueLease Acquire(ZLinkApplicationJobQueue queue)
    {
        Assert.True(queue.TryAcquire(out var lease, ZLinkApplicationJobOrigin.Remote));
        return lease!;
    }

    private static void WaitUntil(Func<bool> condition) =>
        Assert.True(SpinWait.SpinUntil(condition, TestTimeouts.Hang));

    // The loop claims an empty record and returns its permit without dispatch.
    private static void SendEmpty(IDealerSocket dealer)
    {
        using var empty = Message.From(ReadOnlySpan<byte>.Empty);
        dealer.Send().Message(empty).Submit();
    }

    internal sealed class ClaimLog
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);
        internal int LastThread { get; private set; }
        internal bool LastOnThreadPool { get; private set; }

        internal void Record()
        {
            LastThread = Environment.CurrentManagedThreadId;
            LastOnThreadPool = Thread.CurrentThread.IsThreadPoolThread;
            Interlocked.Increment(ref _count);
        }
    }

    private sealed class BlockedThreadPool : IDisposable
    {
        private readonly ManualResetEventSlim _release = new();

        internal BlockedThreadPool()
        {
            var threads = Environment.ProcessorCount;
            ThreadPool.GetMaxThreads(out _, out var completionPorts);
            Assert.True(ThreadPool.SetMinThreads(threads, 1));
            Assert.True(ThreadPool.SetMaxThreads(threads, completionPorts));
            // More items than threads: a thread that finishes other work takes the
            // next one, so a loop continuation queued later never runs.
            for (var index = 0; index < 2 * threads; index++)
                ThreadPool.UnsafeQueueUserWorkItem(_ => _release.Wait(), null);
            if (SpinWait.SpinUntil(IsBlocked, TestTimeouts.Hang))
                return;
            _release.Set();
            Assert.Fail("The ThreadPool kept a free thread.");

            bool IsBlocked()
            {
                ThreadPool.GetAvailableThreads(out var available, out _);
                return available == 0 && ThreadPool.PendingWorkItemCount >= threads;
            }
        }

        public void Dispose() => _release.Set();
    }

    private sealed class ClientServerHost : IDisposable
    {
        private readonly IContext _context = Systems.Zlink.Zlink.CreateContext();
        private readonly CancellationTokenSource _stop = new();
        private readonly ZLinkRuntimeErrorSink _errors = new();
        private readonly ZLinkProcessExecutionPool.ReceiveSource _lease;
        private readonly string _endpoint = $"inproc://permit-server-{Guid.NewGuid():N}";
        private readonly IDealerSocket _dealer;
        private readonly Task _receiving;

        internal ClientServerHost(ulong capacity = 1)
        {
            _lease = ZLinkProcessExecutionPool.CreateReceiveSource(() => Poller);
            Queue = CreateQueue(capacity);
            Router = new ObservedRouter(_context.CreateRouterSocket(), Claims)
            {
                ReadyPeers = ReadyPeers,
            };
            Router.Bind(_endpoint);
            var identity = new ZLinkClientServerServerIdentity(
                "work",
                RoutingId.From("permit-server"),
                1,
                "plaintext",
                1,
                _endpoint
            );
            var dispatcher = new ZLinkClientServerDispatcher(
                null!,
                null!,
                null!,
                static () => false,
                null!
            );
            _receiving = new ZLinkChannelReceiveLoop(null!, dispatcher)
                .RunClientServerLoop(
                    "work",
                    Router,
                    identity,
                    Queue,
                    _errors,
                    _stop.Token,
                    _stop.Token
                )
                .AsTask();
            _dealer = Connect("first");
        }

        internal TestUnderlyingSocketPoller Poller { get; } = new();
        internal ClaimLog Claims { get; } = new();
        internal System.Collections.Concurrent.ConcurrentQueue<RoutingId> ReadyPeers { get; } =
            new();
        internal ObservedRouter Router { get; }
        internal ZLinkApplicationJobQueue Queue { get; }

        internal IDealerSocket Connect(string routingId)
        {
            var dealer = _context.CreateDealerSocket();
            dealer.SetRoutingId(RoutingId.From(routingId));
            dealer.Connect(_endpoint);
            return dealer;
        }

        internal void SendEmpty() => PermitGrantReceiveRoleTests.SendEmpty(_dealer);

        public void Dispose()
        {
            _stop.Cancel();
            Assert.True(_receiving.Wait(TestTimeouts.Hang));
            Assert.Equal(0UL, Queue.GetStatus().CapacityWaiters);
            Queue.Dispose();
            _dealer.Dispose();
            Router.Dispose();
            _lease.DisposeAsync().AsTask().GetAwaiter().GetResult();
            _errors.Dispose();
            _stop.Dispose();
            _context.Dispose();
        }
    }

    private sealed class ObservedRouter(IRouterSocket inner, ClaimLog claims)
        : PressureRouter(inner),
            IRouterSocket
    {
        private int _attempts;

        internal IRouterSocket Native => inner;
        internal int Attempts => Volatile.Read(ref _attempts);
        internal System.Collections.Concurrent.ConcurrentQueue<RoutingId>? ReadyPeers { get; init; }

        public override bool Recv(Received result, RecvFlags flags = RecvFlags.None)
        {
            var received = base.Recv(result, flags);
            if (received)
                claims.Record();
            Interlocked.Increment(ref _attempts);
            return received;
        }

        public new ISocketMonitor MonitorOpen(SocketEvent events = SocketEvent.All)
        {
            var monitor = base.MonitorOpen(events);
            return ReadyPeers is { } peers ? new ObservedMonitor(monitor, peers) : monitor;
        }
    }

    private sealed class ObservedMonitor(
        ISocketMonitor inner,
        System.Collections.Concurrent.ConcurrentQueue<RoutingId> readyPeers
    ) : ISocketMonitor, ITestUnderlyingMonitor
    {
        public ISocketMonitor UnderlyingMonitor => inner;

        public MonitorEvent? Recv(RecvFlags flags = RecvFlags.None)
        {
            var current = inner.Recv(flags);
            if (current is { Event: MonitorEventType.ConnectionReady, RoutingId: { } peer })
                readyPeers.Enqueue(peer);
            return current;
        }

        public MonitorStatus Status() => inner.Status();

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }
}
