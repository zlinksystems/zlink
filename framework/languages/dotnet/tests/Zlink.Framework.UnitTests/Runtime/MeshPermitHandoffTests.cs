using System.Reflection;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class MeshPermitHandoffTests
{
    private const nuint ReceiveSocketSlot = 1;
    private static readonly TimeSpan CompletionBound = TimeSpan.FromSeconds(5);

    // The number of jobs no longer stops RouteMesh, only their memory does (spec 04 §3).
    [Fact]
    public async Task RawIngress_PassesTheJobCountAndStopsAtTheJobMemory()
    {
        const int capacity = 2;
        const int supplied = 8;
        await using var fixture = await RawIngressFixture.CreateAsync(capacity, "memory-stop");
        using var stop = new CancellationTokenSource();
        for (var index = 0; index < supplied; index++)
            fixture.SupplyNodeSend(index);
        // A rotation can end at its 1 ms budget, but it claims at least one record.
        for (var rotation = 0; rotation < supplied; rotation++)
        {
            await fixture.DrainAsync(stop.Token);
            if (fixture.Queue.GetStatus().QueuedApplicationJobs == supplied)
                break;
        }
        var passed = fixture.Queue.GetStatus();
        Assert.Equal((ulong)supplied, passed.QueuedApplicationJobs);
        Assert.Equal(0UL, passed.CapacityWaiters);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, passed.PressureState);

        // With the memory full the source registers its one waiter before it receives,
        // so the next record stays on the ROUTER socket.
        var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        fixture.SupplyNodeSend(supplied);
        await fixture.DrainAsync(stop.Token);
        Assert.Equal(1UL, fixture.Queue.GetStatus().CapacityWaiters);
        Assert.Equal((uint)supplied, fixture.Node.Status().PendingApplicationMessages);
        Assert.False(fixture.Node.RawReceivePermitted);
        Assert.Equal(supplied, fixture.TakeFromSocket());

        fixture.SupplyNodeSend(supplied);
        full.Dispose();
        await fixture.WaitForGrantAsync();
        await fixture.DrainAsync(stop.Token);
        Assert.Equal((uint)supplied + 1, fixture.Node.Status().PendingApplicationMessages);
        DrainAndDisposeApplicationRecords(fixture.Node, supplied + 1);
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, fixture.Queue.JobMemoryBytes);
    }

    [Fact]
    public async Task RawIngress_ReservedPermitConsumptionAllowsSuccessorWaiter()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var socket = context.CreateRouterSocket();
        socket.Bind($"inproc://permit-handoff-{Guid.NewGuid():N}");
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "permit-handoff",
            applicationJobQueue: queue
        );
        using var stop = new CancellationTokenSource();
        node._socket = socket;
        await using var source = CreateReceiveSource(socket);
        node._poller = source;

        // Arrange the producer's published grant, which this drain consumes
        // before a job fills the queue for the successor waiter.
        node._rawReceivePermitted = 1;
        ZLinkApplicationJobQueueLease? held = null;
        try
        {
            await DrainAsync(node, source, stop.Token);
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
            held = await queue.AcquireAsync(stop.Token, ZLinkApplicationJobOrigin.Remote);

            await DrainAsync(node, source, stop.Token);
            Assert.Equal(1UL, queue.GetStatus().CapacityWaiters);
        }
        finally
        {
            stop.Cancel();
            held?.Dispose();
            node._socket = null;
            node._poller = null;
        }
    }

    [Fact]
    public async Task RawIngress_LeasesOnlyClaimedRecordsAndReturnsTheUnclaimedReservation()
    {
        const int capacity = 8;
        const int suppliedRecords = 3;
        await using var fixture = await RawIngressFixture.CreateAsync(capacity, "claimed-only");
        for (var index = 0; index < suppliedRecords; index++)
            fixture.SupplyNodeSend(index);

        // A rotation claims records until the socket is empty or its 1 ms budget
        // ends. Only the claimed records keep a permit.
        for (var rotation = 0; rotation < suppliedRecords; rotation++)
        {
            await fixture.DrainAsync(CancellationToken.None);
            var status = fixture.Queue.GetStatus();
            Assert.Equal(0UL, status.ReservedSupplyPermits);
            Assert.Equal(status.QueuedApplicationJobs, status.PermitsInUse);
            Assert.Equal(0UL, status.CapacityWaiters);
            if (status.QueuedApplicationJobs == suppliedRecords)
                break;
        }
        Assert.Equal((ulong)suppliedRecords, fixture.Queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal((ulong)suppliedRecords, fixture.Queue.GetStatus().PeakPermitsInUse);

        DrainAndDisposeApplicationRecords(fixture.Node, suppliedRecords);
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task RawIngress_FailureDuringClaimReturnsTheHeldAndReservedPermits()
    {
        await using var fixture = await RawIngressFixture.CreateAsync(4, "claim-failure");
        // The producer's handed-over permit and the rotation's reservation are
        // both outstanding when Recv fails on a socket closed by shutdown.
        fixture.Node._rawReceivePermitted = 1;
        var other = await fixture.Queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        await using (var closed = fixture.Context.CreateRouterSocket())
            fixture.Node._socket = closed;
        // DisposeAsync has completed: the poller still holds the open socket.
        await Assert.ThrowsAnyAsync<Exception>(() => fixture.DrainAsync(CancellationToken.None));

        // The independently acquired lease still owns one permit. Both the
        // handed-over permit and the unused counted reservation have returned.
        var status = fixture.Queue.GetStatus();
        Assert.Equal(1UL, status.PermitsInUse);
        Assert.Equal(0UL, status.CapacityWaiters);
        Assert.False(fixture.Node.RawReceivePermitted);
        other.Dispose();

        // Without a waiter the same failure returns a counted reservation.
        await Assert.ThrowsAnyAsync<Exception>(() => fixture.DrainAsync(CancellationToken.None));
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
        Assert.Equal(1UL, fixture.Queue.GetStatus().PeakPermitsInUse);
    }

    // The other children of a received record do not wait: they are already in memory,
    // so refusing them frees nothing (spec 04 §3).
    [Fact]
    public async Task RawIngress_FanoutPostsEveryChildWithItsOwnPermitPastBothLimits()
    {
        const int children = 3;
        await using var fixture = await RawIngressFixture.CreateAsync(
            1,
            "fanout",
            jobMemoryLimitBytes: 1
        );
        for (var index = 0; index < children; index++)
            ((ZLinkManagedSpot)fixture.Node.CreateSpot()).SetSubscription(
                "fanout-channel",
                "fanout-topic"
            );
        var head = ZLinkServiceWireCodec.EncodeLogicalMulticastRecord(
            "fanout-channel",
            "fanout-topic",
            "fanout-source",
            default,
            9
        );
        fixture.Supply(head, 1);
        using var stop = new CancellationTokenSource();
        await fixture.DrainAsync(stop.Token);

        var posted = fixture.Queue.GetStatus();
        Assert.Equal((ulong)children, posted.QueuedApplicationJobs);
        Assert.Equal(0UL, posted.ReservedSupplyPermits);
        Assert.Equal(0UL, posted.CapacityWaiters);
        // Each child counts the whole received record.
        var memory = fixture.Queue.JobMemoryBytes;
        Assert.Equal(0UL, memory % children);
        Assert.True(
            memory / children
                > ApplicationJobQueueTestAccess.MemoryFor(1) + 2UL * (ulong)head.Length
        );

        // The next record waits for memory.
        fixture.SupplyNodeSend(1);
        await fixture.DrainAsync(stop.Token);
        Assert.Equal(1UL, fixture.Queue.GetStatus().CapacityWaiters);
        stop.Cancel();
        Assert.Equal(children, DrainAndDisposeAllApplicationRecords(fixture.Node));
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, fixture.Queue.JobMemoryBytes);
    }

    // While the source waits for memory it cannot see what the peer sent, so the peer's
    // 15 s stand still. Its own probes go on, and what arrived meanwhile is received.
    [Fact]
    public async Task Peer_deadline_stands_still_while_its_records_cannot_be_read()
    {
        const int supplied = 3;
        var time = new ControllableTimeProvider();
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "paused-liveness",
            deadlineTimeProvider: time
        );
        using var stop = new CancellationTokenSource();
        var liveness = fixture.StartLiveness(time);
        Pass(TimeSpan.FromSeconds(10));
        Assert.True(fixture.Peer.Admitted);

        var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        for (var index = 0; index < supplied; index++)
            fixture.SupplyNodeSend(index);
        await fixture.DrainAsync(stop.Token);
        for (var second = 0; second < 20; second++)
        {
            Pass(TimeSpan.FromSeconds(1));
            Assert.True(fixture.Peer.Admitted);
            // Only the next probe bounds the owner's wait.
            Assert.InRange(
                liveness.TimeUntilNextActivity(time.GetTimestamp()),
                TimeSpan.FromMilliseconds(1),
                ZLinkServiceLiveness.ProbeInterval
            );
        }

        full.Dispose();
        await fixture.WaitForGrantAsync();
        // A rotation can end at its 1 ms budget, but it claims at least one record.
        for (var rotation = 0; rotation < supplied; rotation++)
        {
            await fixture.DrainAsync(stop.Token);
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
            Assert.True(fixture.Peer.Admitted);
        }
        Assert.Equal((uint)supplied, fixture.Node.Status().PendingApplicationMessages);
        // Receiving started the 15 s again.
        Pass(TimeSpan.FromSeconds(14));
        Assert.True(fixture.Peer.Admitted);
        Pass(TimeSpan.FromSeconds(1));
        Assert.False(fixture.Peer.Admitted);
        DrainAndDisposeApplicationRecords(fixture.Node, supplied);

        void Pass(TimeSpan duration)
        {
            time.AdvanceMonotonic(duration);
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
        }
    }

    // The time before a wait is not forgotten, so a dead peer is found after 15 s of
    // reading in all, however often the source waits in between.
    [Fact]
    public async Task Repeated_waits_do_not_hide_a_dead_peer()
    {
        var time = new ControllableTimeProvider();
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "dead-peer",
            deadlineTimeProvider: time
        );
        using var stop = new CancellationTokenSource();
        fixture.StartLiveness(time);
        for (var read = 4; read <= 16; read += 4)
        {
            time.AdvanceMonotonic(TimeSpan.FromSeconds(4));
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
            Assert.Equal(read < 15, fixture.Peer.Admitted);

            var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
            await fixture.DrainAsync(stop.Token);
            time.AdvanceMonotonic(TimeSpan.FromSeconds(30));
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
            Assert.Equal(read < 15, fixture.Peer.Admitted);
            full.Dispose();
            await fixture.WaitForGrantAsync();
            await fixture.DrainAsync(stop.Token);
        }
    }

    // A reply arrives on the Completion lane, which the wait does not stop. It starts the
    // 15 s again, and the time still stands until the source reads (transport liveness §3).
    [Fact]
    public async Task Reply_during_a_wait_starts_the_peer_deadline_again_and_keeps_the_wait()
    {
        var time = new ControllableTimeProvider();
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "reply-while-waiting",
            deadlineTimeProvider: time
        );
        using var stop = new CancellationTokenSource();
        var liveness = fixture.StartLiveness(time);
        Pass(TimeSpan.FromSeconds(14));

        var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        await fixture.DrainAsync(stop.Token);
        Pass(TimeSpan.FromSeconds(20));
        liveness.RecordReceived();
        Assert.True(fixture.Node._receiveClock.IsStopped);
        Pass(TimeSpan.FromSeconds(20));
        Assert.True(fixture.Peer.Admitted);

        full.Dispose();
        await fixture.WaitForGrantAsync();
        await fixture.DrainAsync(stop.Token);
        Pass(TimeSpan.FromSeconds(14));
        Assert.True(fixture.Peer.Admitted);
        Pass(TimeSpan.FromSeconds(1));
        Assert.False(fixture.Peer.Admitted);

        void Pass(TimeSpan duration)
        {
            time.AdvanceMonotonic(duration);
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
        }
    }

    // A wait does not hold back a deadline that has passed already. The rotation that
    // begins the wait took its time before it, and still ends the peer.
    [Fact]
    public async Task Peer_deadline_that_passed_before_a_wait_ends_the_peer_in_that_rotation()
    {
        var time = new ControllableTimeProvider();
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "passed-before-wait",
            deadlineTimeProvider: time
        );
        using var stop = new CancellationTokenSource();
        fixture.StartLiveness(time);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(14));
        var rotationBegan = time.GetTimestamp();
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));

        using var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        await fixture.DrainAsync(stop.Token);
        Assert.True(fixture.Node._receiveClock.IsStopped);
        Assert.True(fixture.Peer.Admitted);
        fixture.Node.ProcessInfrastructure(rotationBegan);
        Assert.False(fixture.Peer.Admitted);
    }

    // One socket carries every peer. After a wait a peer's time goes on when the socket
    // reached that peer, not when it read a record of another one (transport liveness §3).
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Peer_deadline_goes_on_at_the_turn_of_that_peer(bool otherSent)
    {
        var time = new ControllableTimeProvider();
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "peer-turn",
            deadlineTimeProvider: time,
            withOther: true
        );
        var other = fixture.Other!;
        using var stop = new CancellationTokenSource();
        fixture.StartLiveness(time);
        other.Peer.Liveness = new ZLinkServiceLiveness(
            time.GetTimestamp(),
            time,
            fixture.Node._receiveClock
        );
        Pass(TimeSpan.FromSeconds(14));

        var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        for (var index = 0; index < 3; index++)
            fixture.SupplyNodeSend(index);
        if (otherSent)
            RawIngressFixture.SupplyNodeSend(other.Dealer, 3);
        await fixture.DrainAsync(stop.Token);
        Pass(TimeSpan.FromSeconds(20));

        // One record of one peer says nothing about the peer whose turn comes next.
        await ReceiveOneAsync();
        Pass(TimeSpan.FromSeconds(2));
        Assert.True(fixture.Peer.Admitted);
        Assert.True(other.Peer.Admitted);

        // The second read reaches the other peer, though the socket never was empty.
        await ReceiveOneAsync();
        Pass(TimeSpan.FromSeconds(1));
        Assert.True(fixture.Peer.Admitted);
        Assert.Equal(otherSent, other.Peer.Admitted);
        full.Dispose();
        Assert.Equal(2, DrainAndDisposeAllApplicationRecords(fixture.Node));

        // The memory fills again before the granted turn, which then has one permit.
        async Task ReceiveOneAsync()
        {
            if (fixture.Queue.GetStatus().CapacityWaiters == 0)
                await fixture.DrainAsync(stop.Token);
            var received = fixture.Node.Status().PendingApplicationMessages;
            full.Dispose();
            await fixture.WaitForGrantAsync();
            full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
            await fixture.DrainAsync(stop.Token);
            Assert.Equal(received + 1, fixture.Node.Status().PendingApplicationMessages);
        }

        void Pass(TimeSpan duration)
        {
            time.AdvanceMonotonic(duration);
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
        }
    }

    // A turn can end at its permits or at its 4 MiB, right after it took the last record.
    // Then no record comes that would start another turn, and the peers' 15 s go on all the
    // same. While the memory is full the source waits for it and does not turn.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Peer_deadline_goes_on_after_the_last_record_of_the_socket(bool endsAtBytes)
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(MeshPermitHandoffTests),
                nameof(Peer_deadline_goes_on_after_the_last_record_of_the_socket)
            )
        )
            return;
        var time = new ControllableTimeProvider();
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller { CaptureIdleWait = true };
        await using var fixture = await RawIngressFixture.CreateAsync(
            4,
            "last-record",
            deadlineTimeProvider: time,
            withOther: true,
            poller: poller
        );
        var other = fixture.Other!;
        using var stop = new CancellationTokenSource();
        fixture.StartLiveness(time);
        other.Peer.Liveness = new ZLinkServiceLiveness(
            time.GetTimestamp(),
            time,
            fixture.Node._receiveClock
        );
        Pass(TimeSpan.FromSeconds(14));

        var full = fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        await fixture.DrainAsync(stop.Token);
        Pass(TimeSpan.FromSeconds(20));
        fixture.SupplyNodeSend(0, endsAtBytes ? (int)ZLinkReceiveBatchBudget.MaximumBytes : 1);
        full.Dispose();
        await fixture.WaitForGrantAsync();
        full = endsAtBytes
            ? null
            : fixture.Queue.CountHeld(ZLinkApplicationJobOrigin.Local, uint.MaxValue);
        await fixture.DrainAsync(stop.Token);
        Assert.Equal(1U, fixture.Node.Status().PendingApplicationMessages);
        Assert.True(fixture.Node._receiveClock.IsStopped);
        Assert.Equal(0UL, fixture.Queue.GetStatus().CapacityWaiters);

        var loop = Task.Run(() => fixture.Node.ReceiveLoopAsync(stop.Token));
        try
        {
            if (full is not null)
            {
                await UntilAsync(() => fixture.Queue.GetStatus().CapacityWaiters == 1);
                // Turns that follow each other without a pause never block in the poller.
                var blocked = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                poller.BlockingWaitObserved = _ => blocked.TrySetResult();
                fixture.Node.SignalReceiveOwner();
                await blocked.Task.WaitAsync(CompletionBound);
                Pass(TimeSpan.FromSeconds(20));
                Assert.True(other.Peer.Admitted);
                Assert.Equal(1UL, fixture.Queue.GetStatus().CapacityWaiters);
                full.Dispose();
            }
            await UntilAsync(() => !fixture.Node._receiveClock.IsStopped);
            Assert.True(other.Peer.Admitted);
            // The other peer sent nothing, so its first 14 s count. The peer whose record
            // was read has its 15 s from that record.
            Pass(TimeSpan.FromSeconds(1));
            Assert.False(other.Peer.Admitted);
            Assert.True(fixture.Peer.Admitted);
            Pass(TimeSpan.FromSeconds(14));
            Assert.False(fixture.Peer.Admitted);
        }
        finally
        {
            full?.Dispose();
            stop.Cancel();
            fixture.Node.SignalReceiveOwner();
            await loop.WaitAsync(CompletionBound);
        }
        Assert.Equal(1, DrainAndDisposeAllApplicationRecords(fixture.Node));

        static async Task UntilAsync(Func<bool> reached)
        {
            using var bound = new CancellationTokenSource(CompletionBound);
            while (!reached())
                await Task.Delay(1, bound.Token);
        }

        void Pass(TimeSpan duration)
        {
            time.AdvanceMonotonic(duration);
            fixture.Node.ProcessInfrastructure(time.GetTimestamp());
        }
    }

    [Fact]
    public async Task RawIngress_SourceAuthorityAdmitsOnlyTheCurrentRouteAndRecordsItsLiveness()
    {
        await using var fixture = await RawIngressFixture.CreateAsync(4, "source-authority");
        var peer = fixture.Peer;
        peer.Liveness = new ZLinkServiceLiveness(0);
        var admittedDeadline = peer.Liveness.DeadlineTimestamp;

        // A record from a route generation the node did not observe is not
        // admitted, is not delivered and records no liveness.
        var current = peer.RouteGeneration;
        peer.RouteGeneration = current + 1;
        fixture.SupplyNodeSend(0);
        await fixture.DrainAsync(CancellationToken.None);
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
        Assert.Equal(0U, fixture.Node.Status().PendingApplicationMessages);
        Assert.Equal(admittedDeadline, peer.Liveness.DeadlineTimestamp);

        // A peer that no longer requires a connection is not a current source.
        peer.RouteGeneration = current;
        peer.State = MeshPeerState.NotRequired;
        fixture.SupplyNodeSend(1);
        await fixture.DrainAsync(CancellationToken.None);
        Assert.Equal(0U, fixture.Node.Status().PendingApplicationMessages);
        Assert.Equal(admittedDeadline, peer.Liveness.DeadlineTimestamp);

        // The current admitted route is delivered and its receipt extends the
        // peer's liveness deadline in the same node turn.
        peer.State = MeshPeerState.Admitted;
        fixture.SupplyNodeSend(2);
        await fixture.DrainAsync(CancellationToken.None);
        Assert.Equal(1U, fixture.Node.Status().PendingApplicationMessages);
        Assert.True(peer.Liveness.DeadlineTimestamp > admittedDeadline);
        Assert.Equal(1, DrainAndDisposeAllApplicationRecords(fixture.Node));
    }

    [Fact]
    public async Task RawIngress_OnlyARequestCarriesItsOneShotNativeReply()
    {
        await using var fixture = await RawIngressFixture.CreateAsync(4, "reply-capture");
        fixture.SupplyNodeSend(0);
        var request = fixture.SupplyNodeRequest(7);
        await fixture.DrainAsync(CancellationToken.None);
        if (fixture.Node.Status().PendingApplicationMessages < 2)
            await fixture.DrainAsync(CancellationToken.None);

        using var ready = new MeshReadyBatch();
        fixture.Node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        Assert.Equal(1, ready.Count);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        Assert.True(claim.Receive(received, RecvFlags.DontWait));
        Assert.Equal(1, received.Count);
        Assert.Equal(MeshRecordKind.NodeSend, received[0].Kind);
        Assert.Null(received[0].CaptureReplyRoute());
        // A second claim owns the request while the first claim is still alive.
        using var requestReady = new MeshReadyBatch();
        fixture.Node.DrainReady(MeshReadyDomains.Application, requestReady, RecvFlags.DontWait);
        Assert.Equal(1, requestReady.Count);
        using var requestReceived = new MeshReceiveBatch();
        Assert.True(requestReady.TakeClaim(0).Receive(requestReceived, RecvFlags.DontWait));
        Assert.Equal(1, requestReceived.Count);
        Assert.Equal(MeshRecordKind.NodeRequest, requestReceived[0].Kind);
        var reply = requestReceived[0].CaptureReplyRoute();
        Assert.NotNull(reply);

        // The capability submits one terminal on the native reply and then
        // refuses any second use with the original InvalidState result.
        using var replyPart = Message.From("reply-7");
        Assert.Equal(SubmitResult.Ok, reply([replyPart]));
        Assert.Equal(SubmitResult.InvalidState, reply([replyPart]));
        fixture.AwaitDealerCompletion();
        var replied = await request.Reply.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                    replied,
                    out var terminal,
                    Zlink.Framework.Runtime.Protocol.ServiceWireV1.MeshOperationKind.NodeRequest
                )
            );
            Assert.Equal(7UL, terminal.Correlation);
        }
        finally
        {
            foreach (var part in replied)
                part.Dispose();
        }
    }

    private static int DrainAndDisposeAllApplicationRecords(ZLinkManagedMeshNode node)
    {
        var records = 0;
        while (true)
        {
            using var ready = new MeshReadyBatch();
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            if (ready.Count == 0)
                break;
            for (var index = 0; index < ready.Count; index++)
            {
                using var claim = ready.TakeClaim(index);
                using var received = new MeshReceiveBatch();
                Assert.True(claim.Receive(received, RecvFlags.DontWait));
                Assert.Equal(1, received.Count);
                records += received.Count;
            }
        }
        return records;
    }

    // A started-free node whose raw ingress reads one inproc ROUTER fed by an
    // admitted dealer peer. Every receive turn is driven by the test.
    private sealed class RawIngressFixture : IAsyncDisposable
    {
        private const ulong SourceGeneration = 17;
        private IDealerSocket _dealer = null!;
        private IRouterSocket _socket = null!;
        private ZLinkProcessExecutionPool.ReceiveSource _source = null!;
        private IPoller? _completionPoller;

        internal Systems.Zlink.IContext Context { get; private init; } = null!;
        internal ZLinkMeshPeer Peer { get; private init; } = null!;
        internal OtherPeer? Other { get; private init; }
        internal ZLinkApplicationJobQueue Queue { get; private init; } = null!;
        internal ZLinkManagedMeshNode Node { get; private init; } = null!;

        internal static async Task<RawIngressFixture> CreateAsync(
            int capacity,
            string name,
            ulong jobMemoryLimitBytes =
                ZLinkApplicationJobQueueCapacityResolver.MaximumJobMemoryBytes,
            TimeProvider? deadlineTimeProvider = null,
            bool withOther = false,
            IPoller? poller = null
        )
        {
            var sourceRid = RoutingId.From($"{name}-source");
            var otherRid = RoutingId.From($"{name}-other");
            var context = Systems.Zlink.Zlink.CreateContext();
            var socket = context.CreateRouterSocket();
            var endpoint = $"inproc://{name}-{Guid.NewGuid():N}";
            socket.Bind(endpoint);
            var (dealer, routeGeneration) = Connect(sourceRid);
            var (otherDealer, otherGeneration) = withOther ? Connect(otherRid) : default;
            var queue = new ZLinkApplicationJobQueue(
                new(ZLinkApplicationJobQueueProfile.Balanced, (ulong)capacity, 1, (ulong)capacity),
                jobMemoryLimitBytes: jobMemoryLimitBytes
            );
            var node = new ZLinkManagedMeshNode(
                context,
                name,
                applicationJobQueue: queue,
                deadlineTimeProvider: deadlineTimeProvider
            );
            AddAdmittedPeer(node, sourceRid, SourceGeneration, routeGeneration);
            var peer = node._peersByRid[sourceRid];
            OtherPeer? other = null;
            if (withOther)
            {
                AddAdmittedPeer(node, otherRid, SourceGeneration, otherGeneration);
                other = new OtherPeer(otherDealer, node._peersByRid[otherRid]);
                var routes = socket.RoutesSnapshot();
                Assert.Equal(2, routes.Count);
                node.ApplySelectedRoutes(routes);
            }
            node._socket = socket;
            var source = CreateReceiveSource(socket, poller);
            node._poller = source;
            await source.ResumeAsync().ConfigureAwait(false);
            return new RawIngressFixture
            {
                Context = context,
                Peer = peer,
                Other = other,
                Queue = queue,
                Node = node,
                _dealer = dealer,
                _socket = socket,
                _source = source,
            };

            (IDealerSocket Dealer, ulong RouteGeneration) Connect(RoutingId routingId)
            {
                var connecting = context.CreateDealerSocket();
                connecting.SetRoutingId(routingId);
                connecting.Connect(endpoint);
                using (var handshake = Message.From("handshake"))
                    connecting.Send().Message(handshake).Submit();
                using var received = Received.Create();
                Assert.True(socket.Recv(received));
                return (connecting, received.RouteGeneration);
            }
        }

        internal Task DrainAsync(CancellationToken stop) =>
            MeshPermitHandoffTests.DrainAsync(Node, _source, stop);

        internal ZLinkServiceLiveness StartLiveness(TimeProvider time) =>
            Peer.Liveness = new ZLinkServiceLiveness(time.GetTimestamp(), time, Node._receiveClock);

        internal sealed record OtherPeer(IDealerSocket Dealer, ZLinkMeshPeer Peer);

        internal async Task WaitForGrantAsync()
        {
            using var bound = new CancellationTokenSource(CompletionBound);
            while (!Node.RawReceivePermitted)
                await Task.Delay(1, bound.Token);
        }

        internal void SupplyNodeSend(int index, int size = 1) =>
            SupplyNodeSend(_dealer, index, size);

        internal static void SupplyNodeSend(IDealerSocket dealer, int index, int size = 1) =>
            Supply(
                dealer,
                ZLinkServiceWireCodec.EncodeApplicationRecord(
                    WireCommand.NodeSend,
                    0,
                    null,
                    default,
                    9
                ),
                index,
                size
            );

        // The record that the node left in Core, by the index it was supplied with.
        internal int TakeFromSocket()
        {
            using var retained = Received.Create();
            Assert.True(_socket.Recv(retained, RecvFlags.DontWait), "Core holds no record.");
            Assert.Equal(ReceivedMessageType.Raw, retained.MessageType);
            Assert.True(
                ZLinkRecordCodec.TryRead(retained.Parts, ZLinkRecordKind.Service, out var record)
            );
            var payload = record.Payload.ToArray();
            var index = payload[^1];
            Assert.Equal(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { new[] { index } }
                ),
                payload
            );
            return index;
        }

        internal RequestSubmission SupplyNodeRequest(int correlation)
        {
            using var header = Message.From(
                ZLinkServiceWireCodec.EncodeApplicationRecord(
                    WireCommand.NodeRequest,
                    checked((ulong)correlation),
                    null,
                    default,
                    9
                )
            );
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { new byte[] { checked((byte)correlation) } }
                )
            );
            // A dealer request needs a completion owner; the test waits on it.
            if (_completionPoller is null)
            {
                _completionPoller = Systems.Zlink.Zlink.CreatePoller();
                _completionPoller.Add(_dealer, PollEventFlags.PollCompletion, 1);
            }
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                header.AsReadOnlySpan(),
                payload.AsReadOnlySpan()
            );
            var submission = _dealer
                .Request()
                .Message(record)
                .Timeout(TimeSpan.FromSeconds(30))
                .Async();
            Assert.Equal(SubmitResult.Ok, submission.Result);
            return submission;
        }

        // Blocks until the dealer's completion owner reports a ready completion.
        internal void AwaitDealerCompletion()
        {
            var events = new PollEvent[1];
            Assert.Equal(1, _completionPoller!.Wait(events, TimeSpan.FromSeconds(5)));
        }

        internal void Supply(byte[] head, int index) => Supply(_dealer, head, index);

        private static void Supply(IDealerSocket dealer, byte[] head, int index, int size = 1)
        {
            var content = new byte[size];
            content[^1] = checked((byte)index);
            using var header = Message.From(head);
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { content }
                )
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                header.AsReadOnlySpan(),
                payload.AsReadOnlySpan()
            );
            var submission = dealer.Send().Message(record).Async();
            Assert.Equal(SubmitResult.Ok, submission.Result);
            Assert.True(submission.EnsureAcceptedAsync().IsCompletedSuccessfully);
        }

        public async ValueTask DisposeAsync()
        {
            Node._socket = null;
            Node._poller = null;
            await Node.DisposeAsync();
            Queue.Dispose();
            _completionPoller?.Dispose();
            await _source.DisposeAsync();
            await _socket.DisposeAsync();
            await _dealer.DisposeAsync();
            if (Other is { } other)
                await other.Dealer.DisposeAsync();
            await Context.DisposeAsync();
        }
    }

    private static ZLinkProcessExecutionPool.ReceiveSource CreateReceiveSource(
        IRouterSocket socket,
        IPoller? poller = null
    )
    {
        var source = ZLinkProcessExecutionPool.CreateReceiveSource(
            poller is null ? null : () => poller
        );
        source.Add(
            socket,
            PollEventFlags.PollIn | PollEventFlags.PollCompletion | PollEventFlags.PollErr,
            ReceiveSocketSlot
        );
        return source;
    }

    private static async Task DrainAsync(
        ZLinkManagedMeshNode node,
        ZLinkProcessExecutionPool.ReceiveSource source,
        CancellationToken stop
    )
    {
        await source.ResumeAsync().ConfigureAwait(false);
        Drain(node, stop);
    }

    private static void Drain(ZLinkManagedMeshNode node, CancellationToken stop) =>
        node.DrainRawSocket(stop);

    private static void AddAdmittedPeer(
        ZLinkManagedMeshNode node,
        RoutingId routingId,
        ulong lifecycleGeneration,
        ulong routeGeneration
    )
    {
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = routingId,
            PhysicalRoutingId = routingId,
            LifecycleGeneration = lifecycleGeneration,
            RouteGeneration = routeGeneration,
            Admission = new ZLinkServiceWireCodec.AdmissionRecord(
                "permit-ingress",
                ZLinkServiceSecurityIdentity.Plaintext,
                "inproc://permit-source",
                lifecycleGeneration,
                1,
                new Dictionary<string, uint>(),
                0,
                0,
                0,
                1,
                0,
                0,
                0,
                0,
                null
            ),
            State = MeshPeerState.Admitted,
            Admitted = true,
        };
        node._peersByRid.Add(routingId, peer);
    }

    private static void DrainAndDisposeApplicationRecords(
        ZLinkManagedMeshNode node,
        int expectedRecords
    )
    {
        for (var index = 0; index < expectedRecords; index++)
        {
            using var ready = new MeshReadyBatch();
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(1, ready.Count);
            using var claim = ready.TakeClaim(0);
            using var received = new MeshReceiveBatch();
            Assert.True(claim.Receive(received, RecvFlags.DontWait));
            Assert.Equal(1, received.Count);
            Assert.Equal(MeshRecordKind.NodeSend, received[0].Kind);
        }
        Assert.Equal(0U, node.Status().PendingApplicationMessages);
    }
}
