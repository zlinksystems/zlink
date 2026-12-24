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

    [Fact]
    public async Task RawIngress_StopsReceivingAtApplicationPermitCapacity()
    {
        const int capacity = 2;
        const int suppliedRecords = 32;
        const ulong sourceGeneration = 17;
        var sourceRid = RoutingId.From("permit-source");

        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var dealer = context.CreateDealerSocket();
        await using var socket = context.CreateRouterSocket();
        var endpoint = $"inproc://permit-ingress-{Guid.NewGuid():N}";
        dealer.SetRoutingId(sourceRid);
        socket.Bind(endpoint);
        dealer.Connect(endpoint);

        // The blocking handshake establishes the inproc route without a timed
        // retry before the records under test are submitted.
        using (var handshake = Message.From("handshake"))
            dealer.Send().Message(handshake).Submit();
        ulong routeGeneration;
        using (var received = Received.Create())
        {
            Assert.True(socket.Recv(received));
            routeGeneration = received.RouteGeneration;
        }

        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(capacity)
        );
        await using var node = new ZLinkManagedMeshNode(
            context,
            "permit-ingress",
            applicationJobQueue: queue
        );
        using var stop = new CancellationTokenSource();
        AddAdmittedPeer(node, sourceRid, sourceGeneration, routeGeneration);
        node._socket = socket;
        await using var source = CreateReceiveSource(socket);
        node._poller = source;

        try
        {
            var firstFill = FillIngressAsync();
            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                        firstFill.IsCompleted
                        || (
                            Volatile.Read(ref source.Waiting)
                            && Volatile.Read(ref source.Continuation) is not null
                            && Volatile.Read(ref source.Deadline) == long.MaxValue
                        ),
                    CompletionBound
                )
            );
            Assert.False(firstFill.IsCompleted);
            for (var index = 0; index < suppliedRecords; index++)
            {
                using var header = Message.From(
                    ZLinkServiceWireCodec.EncodeApplicationRecord(
                        WireCommand.NodeSend,
                        0,
                        null,
                        default,
                        9
                    )
                );
                using var payload = Message.From(
                    ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                        new ReadOnlyMemory<byte>[] { new byte[] { checked((byte)index) } }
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

            await firstFill;
            var atCapacity = queue.GetStatus();
            Assert.Equal((ulong)capacity, atCapacity.QueuedApplicationJobs);
            Assert.Equal((ulong)capacity, atCapacity.PermitsInUse);
            Assert.Equal((ulong)capacity, atCapacity.PeakPermitsInUse);
            Assert.Equal((uint)capacity, node.Status().PendingApplicationMessages);

            // With both permits owned by queued records, the next
            // drain registers its one waiter and returns before Recv. The next
            // ordinary record is therefore still on the ROUTER socket.
            // An inactive source masks PollIn. Re-arm it and take the actual
            // readable turn before checking the permit-blocked source twice.
            Assert.True(
                await DrainWhenReadableAsync(node, source, stop.Token, Timeout.InfiniteTimeSpan)
            );
            Assert.False(await DrainWhenReadableAsync(node, source, stop.Token, TimeSpan.Zero));
            Assert.False(await DrainWhenReadableAsync(node, source, stop.Token, TimeSpan.Zero));
            Assert.Equal(1UL, queue.GetStatus().CapacityWaiters);
            Assert.Equal((uint)capacity, node.Status().PendingApplicationMessages);
            using var retained = Received.Create();
            Assert.True(socket.Recv(retained, RecvFlags.DontWait));
            Assert.Equal(ReceivedMessageType.Raw, retained.MessageType);
            Assert.True(
                ZLinkRecordCodec.TryRead(
                    retained.Parts,
                    ZLinkRecordKind.Service,
                    out var bufferedRecord
                )
            );
            Assert.Equal(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { new byte[] { capacity } }
                ),
                bufferedRecord.Payload.ToArray()
            );

            // Releasing the claimed records frees both queued leases. The
            // second wave must be admitted from the remaining socket records.
            stop.Cancel();
            DrainAndDisposeApplicationRecords(node, capacity);
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);

            // This fixture canceled the permit waiter that would re-enable data receive.
            source.Modify(
                socket,
                PollEventFlags.PollIn | PollEventFlags.PollCompletion | PollEventFlags.PollErr
            );
            await FillIngressAsync();
            var secondWave = queue.GetStatus();
            Assert.Equal((ulong)capacity, secondWave.QueuedApplicationJobs);
            Assert.Equal((ulong)capacity, secondWave.PermitsInUse);
            Assert.Equal((uint)capacity, node.Status().PendingApplicationMessages);
            DrainAndDisposeApplicationRecords(node, capacity);
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        }
        finally
        {
            stop.Cancel();
            node._socket = null;
            node._poller = null;
        }

        async Task FillIngressAsync()
        {
            // Each readable turn claims at least one supplied record, even if
            // scheduling consumes its time budget before the first receive.
            for (var turn = 0; turn < capacity; turn++)
            {
                Assert.True(
                    await DrainWhenReadableAsync(
                        node,
                        source,
                        CancellationToken.None,
                        Timeout.InfiniteTimeSpan
                    )
                );
                if (queue.GetStatus().PermitsInUse == capacity)
                    return;
            }
        }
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

        // Arrange the producer's published reservation, which this drain consumes
        // before a job fills the queue for the successor waiter.
        node._reservedRawApplicationPermits = queue.TryReserveBatch(
            1,
            ZLinkApplicationJobOrigin.Remote
        );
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

        // A rotation reserves every free permit, claims records until the socket
        // is empty or its 1 ms budget ends, and returns the unclaimed permits
        // from its single return point. Only the claimed records keep a permit.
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
        Assert.Equal((ulong)capacity, fixture.Queue.GetStatus().PeakPermitsInUse);

        DrainAndDisposeApplicationRecords(fixture.Node, suppliedRecords);
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task RawIngress_FailureDuringClaimReturnsTheHeldAndReservedPermits()
    {
        await using var fixture = await RawIngressFixture.CreateAsync(4, "claim-failure");
        // The producer's handed-over permit and the rotation's reservation are
        // both outstanding when Recv fails on a socket closed by shutdown.
        fixture.Node._reservedRawApplicationPermits = fixture.Queue.TryReserveBatch(
            1,
            ZLinkApplicationJobOrigin.Remote
        );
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
        Assert.Equal(0, fixture.Node._reservedRawApplicationPermits);
        other.Dispose();

        // Without a waiter the same failure returns a counted reservation.
        await Assert.ThrowsAnyAsync<Exception>(() => fixture.DrainAsync(CancellationToken.None));
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
        // The handed-over permit, the other job and the three permits left beside that job;
        // a reservation takes no job memory, so it does not lower what a rotation may reserve.
        Assert.Equal(5UL, fixture.Queue.GetStatus().PeakPermitsInUse);
    }

    [Fact]
    public async Task RawIngress_FanoutTakesOnePermitPerChildAndKeepsTheRestForTheNextPermit()
    {
        const int capacity = 2;
        await using var fixture = await RawIngressFixture.CreateAsync(capacity, "fanout");
        var spots = Enumerable
            .Range(0, 3)
            .Select(_ => fixture.Node.CreateSpot())
            .Cast<ZLinkManagedSpot>()
            .ToArray();
        foreach (var spot in spots)
            spot.SetSubscription("fanout-channel", "fanout-topic");
        fixture.Supply(
            ZLinkServiceWireCodec.EncodeLogicalMulticastRecord(
                "fanout-channel",
                "fanout-topic",
                "fanout-source",
                default,
                9
            ),
            1
        );
        using var stop = new CancellationTokenSource();

        // The record's permit admits the first child and the next permit the
        // second. A rotation that ends at its time budget hands the next free
        // permit to the source at once, so at most two rotations post both.
        for (var rotation = 0; rotation < capacity; rotation++)
        {
            await fixture.DrainAsync(stop.Token);
            if (fixture.Queue.GetStatus().QueuedApplicationJobs == capacity)
                break;
        }
        // The third child waits for a later permit as this source's one waiter.
        var first = fixture.Queue.GetStatus();
        Assert.Equal(2UL, first.QueuedApplicationJobs);
        Assert.Equal(0UL, first.ReservedSupplyPermits);
        Assert.Equal(1UL, first.CapacityWaiters);
        Assert.NotNull(fixture.Node._pendingRawMulticast);
        Assert.Equal(0, fixture.Node._reservedRawApplicationPermits);

        stop.Cancel();
        Assert.Equal(0UL, fixture.Queue.GetStatus().CapacityWaiters);
        Assert.Equal(2, DrainAndDisposeAllApplicationRecords(fixture.Node));
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);

        // The handed-over permit admits the last child. The rotation tops its
        // budget up to two; the unclaimed permit returns when the socket is empty.
        fixture.Node._reservedRawApplicationPermits = fixture.Queue.TryReserveBatch(
            1,
            ZLinkApplicationJobOrigin.Remote
        );
        await fixture.DrainAsync(CancellationToken.None);
        var last = fixture.Queue.GetStatus();
        Assert.Equal(1UL, last.QueuedApplicationJobs);
        Assert.Equal(0UL, last.ReservedSupplyPermits);
        Assert.Null(fixture.Node._pendingRawMulticast);
        Assert.Equal(1, DrainAndDisposeAllApplicationRecords(fixture.Node));
        Assert.Equal(0UL, fixture.Queue.GetStatus().PermitsInUse);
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
        internal ZLinkApplicationJobQueue Queue { get; private init; } = null!;
        internal ZLinkManagedMeshNode Node { get; private init; } = null!;

        internal static async Task<RawIngressFixture> CreateAsync(int capacity, string name)
        {
            var sourceRid = RoutingId.From($"{name}-source");
            var context = Systems.Zlink.Zlink.CreateContext();
            var dealer = context.CreateDealerSocket();
            var socket = context.CreateRouterSocket();
            var endpoint = $"inproc://{name}-{Guid.NewGuid():N}";
            dealer.SetRoutingId(sourceRid);
            socket.Bind(endpoint);
            dealer.Connect(endpoint);
            using (var handshake = Message.From("handshake"))
                dealer.Send().Message(handshake).Submit();
            ulong routeGeneration;
            using (var received = Received.Create())
            {
                Assert.True(socket.Recv(received));
                routeGeneration = received.RouteGeneration;
            }
            var queue = new ZLinkApplicationJobQueue(
                new(ZLinkApplicationJobQueueProfile.Balanced, (ulong)capacity, 1, (ulong)capacity)
            );
            var node = new ZLinkManagedMeshNode(context, name, applicationJobQueue: queue);
            AddAdmittedPeer(node, sourceRid, SourceGeneration, routeGeneration);
            var peer = node._peersByRid[sourceRid];
            node._socket = socket;
            var source = CreateReceiveSource(socket);
            node._poller = source;
            await source.ResumeAsync().ConfigureAwait(false);
            return new RawIngressFixture
            {
                Context = context,
                Peer = peer,
                Queue = queue,
                Node = node,
                _dealer = dealer,
                _socket = socket,
                _source = source,
            };
        }

        internal Task DrainAsync(CancellationToken stop) =>
            MeshPermitHandoffTests.DrainAsync(Node, _source, stop);

        internal void SupplyNodeSend(int index) =>
            Supply(
                ZLinkServiceWireCodec.EncodeApplicationRecord(
                    WireCommand.NodeSend,
                    0,
                    null,
                    default,
                    9
                ),
                index
            );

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

        internal void Supply(byte[] head, int index)
        {
            using var header = Message.From(head);
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(
                    new ReadOnlyMemory<byte>[] { new byte[] { checked((byte)index) } }
                )
            );
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                header.AsReadOnlySpan(),
                payload.AsReadOnlySpan()
            );
            var submission = _dealer.Send().Message(record).Async();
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
            await Context.DisposeAsync();
        }
    }

    private static ZLinkProcessExecutionPool.ReceiveSource CreateReceiveSource(IRouterSocket socket)
    {
        var source = ZLinkProcessExecutionPool.CreateReceiveSource();
        source.Add(
            socket,
            PollEventFlags.PollIn | PollEventFlags.PollCompletion | PollEventFlags.PollErr,
            ReceiveSocketSlot
        );
        return source;
    }

    private static async Task<bool> DrainWhenReadableAsync(
        ZLinkManagedMeshNode node,
        ZLinkProcessExecutionPool.ReceiveSource source,
        CancellationToken stop,
        TimeSpan waitBound
    )
    {
        var events = new ZLinkProcessExecutionPool.ReceiveEvent[1];
        if (
            await source.WaitAsync(events, waitBound).ConfigureAwait(false) == 0
            || (events[0].Revents & PollEventFlags.PollIn) == 0
        )
            return false;
        Drain(node, stop);
        return true;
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
