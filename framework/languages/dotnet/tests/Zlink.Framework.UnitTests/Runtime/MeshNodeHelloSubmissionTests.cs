using System.Diagnostics;
using Google.Protobuf;
using Zlink.Framework.Runtime.Messaging;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class MeshNodeHelloSubmissionTests
{
    private const string MeshName = "hello-submission";
    private static readonly TimeSpan ObservationTimeout = TimeSpan.FromSeconds(2);

    [Fact]
    public async Task RequestResultsFollowRouteObservation()
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var source = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            directRequestSocket: source,
            deadlineTimeProvider: time
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var rid = RoutingId.From("results-peer");
        peer.SetRoutingId(rid);
        peer.Bind("tcp://127.0.0.1:0");
        var endpoint = peer.Options.LastEndpoint;
        poller.Add(peer, PollEventFlags.PollIn, 1);
        var local = RoutingId.From("results-local");
        source.SetRoutingId(local);
        using var routes = Systems.Zlink.Zlink.CreatePoller();
        routes.Add(source, PollEventFlags.PollRoute | PollEventFlags.PollCompletion, 1);
        var events = new PollEvent[1];
        node.SetRoutingId(local);
        node.SetAdvertisedEndpoint("tcp://127.0.0.1:12345");
        var intent = node.ConnectPeer(endpoint, rid);
        source.Connect(endpoint);
        Assert.Equal(1, routes.Wait(events, ObservationTimeout));
        Assert.True((events[0].Revents & PollEventFlags.PollRoute) != 0);
        var route = Assert.Single(source.RoutesSnapshot());
        node.ApplySelectedRoutes([route]);
        ManagementTurn(node);
        await CompleteSubmissions(node);
        Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var descriptor, out _)
        );
        node.ProcessAdmission(rid, route.RouteGeneration, WireCommand.Hello, descriptor, null);
        node.ProcessAdmission(rid, route.RouteGeneration, WireCommand.Admit, descriptor, null);
        node.RemovePeerConnection(intent);
        Assert.Equal(1, routes.Wait(events, ObservationTimeout));
        Assert.True((events[0].Revents & PollEventFlags.PollRoute) != 0);
        Assert.Equal(route.RouteGeneration, node.ObservePeerRoute(rid).ReadyGeneration);
        using var first = Message.From("first");
        var refused = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
            node.RequestToOwnerNodeAsync(rid, [first], ObservationTimeout, CancellationToken.None)
                .AsTask()
                .WaitAsync(ObservationTimeout)
        );
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, refused.Result);

        node.ApplySelectedRoutes(source.RoutesSnapshot());
        Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);
        using var second = Message.From("second");
        var waiting = node.RequestToOwnerNodeAsync(
                rid,
                [second],
                ObservationTimeout,
                CancellationToken.None
            )
            .AsTask();
        using var guard = new CancellationTokenSource(ObservationTimeout);
        while (node.PendingOperationCount == 0)
        {
            guard.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
        Assert.False(waiting.IsCompleted);
        time.AdvanceMonotonic(ObservationTimeout);
        node.ExpireOperations();
        var expired = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            waiting.WaitAsync(ObservationTimeout)
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, expired.Result);
    }

    [Fact]
    public async Task IntentRemovalDuringAdmissionWaitEndsRequestBeforeRouteRemoval()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"admission-wait-peer-{suffix}");
        var endpoint = $"inproc://admission-wait-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"admission-wait-local-{suffix}"));
        node.Start();
        var intent = node.ConnectPeer(endpoint, peerRid);
        Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        await CompleteSubmissions(node);
        var route = node.ObservePeerRoute(peerRid);
        Assert.NotEqual(0UL, route.SelectedGeneration);
        Assert.Equal(0UL, route.ReadyGeneration);

        using var payload = Message.From("waiting-for-admit");
        var request = node.RequestToNodeDirectAsync(
                peerRid,
                [payload],
                SendFlags.None,
                null,
                ObservationTimeout,
                CancellationToken.None
            )
            .AsTask();
        using var registrationBound = new CancellationTokenSource(ObservationTimeout);
        while (node.PendingOperationCount == 0)
        {
            registrationBound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        node.RemovePeerConnection(intent);
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            request.WaitAsync(ObservationTimeout)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(0, node.PendingOperationCount);
    }

    [Fact]
    public async Task RemovingUnresolvedIntentRetiresItsHelloSubmission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        using var releaseOwner = new ManualResetEventSlim();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"unresolved-peer-{suffix}");
        var endpoint = $"inproc://unresolved-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"unresolved-local-{suffix}"));
        node.Start();

        var intent = node.ConnectPeer(endpoint);
        Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        await CompleteSubmissions(node);

        var ownerHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var held = 0;
        node.SetPeerAdmissionSealGate(() =>
        {
            if (Interlocked.Exchange(ref held, 1) == 0)
            {
                ownerHeld.TrySetResult();
                releaseOwner.Wait();
            }
            return false;
        });
        node.SignalReceiveOwner();
        try
        {
            await ownerHeld.Task.WaitAsync(ObservationTimeout);
            node.RemovePeerConnection(intent);
            Assert.Equal(-1, node._admissionActivityTicks);
        }
        finally
        {
            releaseOwner.Set();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CrossedHello_RetainsSnapshotUntilMatchingAdmit(bool admitBeforeHello)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"snapshot-peer-{suffix}");
        var endpoint = $"inproc://snapshot-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"snapshot-local-{suffix}"));
        var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var hello, out _)
        );
        var injected = 0;
        node.SetPeerAdmissionSealGate(() =>
        {
            if (Interlocked.Exchange(ref injected, 1) == 0)
            {
                node.ProcessAdmission(
                    peerRid,
                    node.ObservePeerRoute(peerRid).SelectedGeneration,
                    WireCommand.Hello,
                    hello,
                    node._socket!.Send(peerRid)
                );
                node.AddChannel("publication");
                if (admitBeforeHello)
                    node.ProcessAdmission(
                        peerRid,
                        node.ObservePeerRoute(peerRid).SelectedGeneration,
                        WireCommand.Admit,
                        hello,
                        null
                    );
            }
            return false;
        });
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        var admit = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Admit, admit.Command);
        Assert.Equal(1UL, admit.Record.DescriptorRevision);
        var firstHello = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, firstHello.Command);
        Assert.Equal(1UL, firstHello.Record.DescriptorRevision);
        Assert.Equal(
            admit.Bytes,
            ZLinkServiceWireCodec.EncodeRouteAdmission(WireCommand.Admit, firstHello.Record)
        );
        await CompleteSubmissions(node);
        Assert.Equal(0U, node.Status().AdmittedPeerCount);
        node.ProcessAdmission(
            peerRid,
            node.ObservePeerRoute(peerRid).SelectedGeneration,
            WireCommand.Admit,
            hello,
            null
        );
        var update = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Update, update.Command);
        Assert.Equal(2UL, update.Record.DescriptorRevision);
        node.ProcessAdmission(
            peerRid,
            node.ObservePeerRoute(peerRid).SelectedGeneration,
            WireCommand.Hello,
            hello,
            node._socket!.Send(peerRid)
        );
        var duplicateResponse = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Admit, duplicateResponse.Command);
        Assert.Equal(2UL, duplicateResponse.Record.DescriptorRevision);
        node.AddChannel("after-admission");
        var laterUpdate = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Update, laterUpdate.Command);
        Assert.Equal(3UL, laterUpdate.Record.DescriptorRevision);
        await CompleteSubmissions(node);
    }

    [Fact]
    public async Task ReplacementRequiresItsOwnAcceptedHelloAndRetriesAfterEarlyAdmit()
    {
        var scheduler = new GatedTaskScheduler();
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var source = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            directRequestSocket: source,
            deadlineTimeProvider: time,
            routedSubmitScheduler: scheduler
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var rid = RoutingId.From("replacement-peer");
        var endpoint = $"inproc://replacement-{Guid.NewGuid():N}";
        peer.SetRoutingId(rid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        var localRid = RoutingId.From("replacement-local");
        source.SetRoutingId(localRid);
        source.Connect(endpoint);
        using var driver = new TestCompletionPollerDriver(source);
        node.SetRoutingId(localRid);
        node.SetAdvertisedEndpoint(endpoint + "-local");
        node.ConnectPeer(endpoint, rid);
        var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var descriptor, out _)
        );

        try
        {
            // Drive route observations explicitly, with no background management or clock advance.
            node.ApplySelectedRoutes([new RouterRoute(rid, 11)]);
            ManagementTurn(node);
            await scheduler.Queued.WaitAsync(ObservationTimeout);
            await scheduler.ReleaseNextAsync().WaitAsync(ObservationTimeout);
            await CompleteSubmissions(node);
            Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);

            node.ApplySelectedRoutes([new RouterRoute(rid, 12)]);
            node.ProcessAdmission(rid, 12, WireCommand.Admit, descriptor, null);
            Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);
            node.ProcessAdmission(rid, 12, WireCommand.Hello, descriptor, null);
            node.ProcessAdmission(rid, 11, WireCommand.Admit, descriptor, null);
            Assert.Equal(12UL, node._peersByRid[rid].RouteGeneration);
            Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);

            ManagementTurn(node);
            node.ProcessAdmission(rid, 12, WireCommand.Admit, descriptor, null);
            Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);
            ManagementTurn(node);
            var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            node.ReceiveWakeObserver = () => wake.TrySetResult();
            await scheduler.ReleaseAsync().WaitAsync(ObservationTimeout);
            await wake.Task.WaitAsync(ObservationTimeout);
            node.ReceiveWakeObserver = null;
            await CompleteSubmissions(node);
            var first = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, first.Command);
            Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);

            ManagementTurn(node);
            await CompleteSubmissions(node);
            var retry = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, retry.Command);
            Assert.Equal(first.Bytes, retry.Bytes);
            node.ProcessAdmission(rid, 11, WireCommand.Admit, descriptor, null);
            Assert.Equal(12UL, node._peersByRid[rid].RouteGeneration);
            Assert.Equal(0UL, node.ObservePeerRoute(rid).ReadyGeneration);
            node.ProcessAdmission(rid, 12, WireCommand.Admit, descriptor, null);
            Assert.Equal(12UL, node.ObservePeerRoute(rid).ReadyGeneration);
        }
        finally
        {
            await scheduler.ReleaseAsync();
        }
    }

    [Fact]
    public async Task HelloBeforeFirstSubmission_DoesNotSuppressLocalHello()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"first-peer-{suffix}");
        var endpoint = $"inproc://first-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"first-local-{suffix}"));
        var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var hello, out _)
        );
        var injected = 0;
        node.SetPeerAdmissionSealGate(() =>
        {
            // Management has collected the first HELLO, but has not created its submission.
            if (Interlocked.Exchange(ref injected, 1) == 0)
                node.ProcessAdmission(
                    peerRid,
                    node.ObservePeerRoute(peerRid).SelectedGeneration,
                    WireCommand.Hello,
                    hello,
                    null
                );
            return false;
        });
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        Assert.Equal(1, injected);
        Assert.Equal(0U, node.Status().AdmittedPeerCount);
        await CompleteSubmissions(node);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HelloOnly_RequiresRemoteAdmitAndKeepsRetrying(bool listenOnly)
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: time
        );
        using var monitor = node.OpenMonitor();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"admit-peer-{suffix}");
        var localRid = RoutingId.From($"admit-local-{suffix}");
        var endpoint = $"inproc://admit-peer-{suffix}";
        var localEndpoint = $"inproc://admit-local-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(localRid);
        node.SetBind(localEndpoint);
        node.AddChannel(MeshName);
        node.Start();
        byte[]? firstHelloBytes = null;
        if (listenOnly)
            peer.Connect(localEndpoint);
        else
        {
            node.ConnectPeer(endpoint, peerRid);
            var firstHello = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, firstHello.Command);
            firstHelloBytes = firstHello.Bytes;
            await CompleteSubmissions(node);
        }
        var helloBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        using (var hello = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, helloBytes))
            await peer.Send(localRid).Message(hello).Async().EnsureAcceptedAsync();
        Assert.Equal(WireCommand.Admit, ReceiveAdmission(peer, poller).Command);
        await CompleteSubmissions(node);
        Assert.Equal(0U, node.Status().AdmittedPeerCount);
        Assert.Equal(0UL, monitor.Status().PeerAdmitted);
        Assert.Equal(0UL, node.ObservePeerRoute(peerRid).ReadyGeneration);
        Assert.False(
            await node._lane.RunAsync(() => node._channelSelection.TrySelect(MeshName, out _))
        );
        using (var payload = Message.From("not-ready"u8))
        {
            Assert.Equal(SubmitResult.NotConnected, node.SendToNode(peerRid, [payload]));
            // Submit §5 accepts a request while service admission is pending;
            // its original operation still owns the deadline.
            var completion = new TaskCompletionSource<RequestResult>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var timeout = TimeSpan.FromMilliseconds(1);
            Assert.Equal(
                SubmitResult.Ok,
                node.RequestToNode(
                    peerRid,
                    [payload],
                    (result, replies) =>
                    {
                        foreach (var reply in replies)
                            reply.Dispose();
                        completion.TrySetResult(result);
                    },
                    timeout
                )
            );
            Assert.False(completion.Task.IsCompleted);
            Assert.Equal(1, node.PendingOperationCount);
            time.AdvanceMonotonic(timeout);
            Assert.Equal(
                RequestResult.TimedOut,
                await completion.Task.WaitAsync(ObservationTimeout)
            );
            Assert.Equal(0, node.PendingOperationCount);
        }
        ManagementTurn(node);
        await CompleteSubmissions(node);
        if (listenOnly)
        {
            var firstHello = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, firstHello.Command);
            firstHelloBytes = firstHello.Bytes;
            await CompleteSubmissions(node);
        }
        if (listenOnly)
        {
            // Removing another endpoint intent must not retire this inbound exchange.
            var unrelated = node.ConnectPeer(
                $"inproc://unrelated-{suffix}",
                RoutingId.From($"unrelated-{suffix}")
            );
            node.RemovePeerConnection(unrelated);
            node.PublishDraining();
            await CompleteSubmissions(node);
            // Publication waits for the remote ADMIT; the inbound exchange retains its snapshot.
            using var received = Received.Create();
            while (peer.Recv(received, RecvFlags.DontWait))
                Assert.False(
                    ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                        RawMeshPeerAdmission.ServiceHead(received.Parts),
                        out _,
                        out _,
                        out _
                    )
                );
        }
        for (var period = 0; period < 2; period++)
        {
            time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
            ManagementTurn(node);
            await CompleteSubmissions(node);
            var retry = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, retry.Command);
            Assert.Equal(firstHelloBytes, retry.Bytes);
            await CompleteSubmissions(node);
            Assert.Equal(0U, node.Status().AdmittedPeerCount);
        }
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                helloBytes,
                out _,
                out var admission,
                out _
            )
        );
        var generation = node.ObservePeerRoute(peerRid).SelectedGeneration;
        for (var duplicate = 0; duplicate < 2; duplicate++)
            node.ProcessAdmission(peerRid, generation, WireCommand.Admit, admission, null);
        await CompleteSubmissions(node);
        Assert.Equal(1U, node.Status().AdmittedPeerCount);
        Assert.Equal(1UL, monitor.Status().PeerAdmitted);
        Assert.Equal(generation, node.ObservePeerRoute(peerRid).ReadyGeneration);
        await node._lane.RunAsync(() =>
        {
            Assert.True(node._channelSelection.TrySelect(MeshName, out var selected));
            Assert.Equal(peerRid, selected);
        });
        for (var period = 0; period < 2; period++)
        {
            time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
            ManagementTurn(node);
            await CompleteSubmissions(node);
            AssertNoHello(peer);
        }
        // The retries stopped because the peer is admitted, not because it is gone.
        Assert.Equal(1U, node.Status().AdmittedPeerCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ManagementBeforeAdmissionDue_DoesNotEnterInboundOperationLane(bool pending)
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: time
        );
        var lane = node._inboundOperationLane;
        await lane.RunAsync(() =>
        {
            if (pending)
                node._admissionActivityTicks = time.GetTimestamp();
            time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval - TimeSpan.FromTicks(1));
            // Re-entering this lane throws. Every completed rotation therefore
            // proves that management made zero inbound-operation lane calls.
            const int rotations = 64;
            var completed = 0;
            for (; completed < rotations; completed++)
                ManagementTurn(node);
            Assert.Equal(rotations, completed);
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CrossedHello_AdmitUsesOriginalHelloDescriptor(bool changeDescriptor)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"crossed-peer-{suffix}");
        var localRid = RoutingId.From($"crossed-local-{suffix}");
        var endpoint = $"inproc://crossed-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(localRid);
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        var hello = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, hello.Command);
        Assert.Equal(1UL, hello.Record.DescriptorRevision);
        await CompleteSubmissions(node);
        if (changeDescriptor)
            node.PublishDraining();

        using (
            var message = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Hello,
                    MeshName,
                    endpoint,
                    17,
                    1,
                    new Dictionary<string, uint> { [MeshName] = 100 }
                )
            )
        )
            await peer.Send(localRid).Message(message).Async().EnsureAcceptedAsync();
        var response = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Admit, response.Command);
        Assert.Equal(hello.Record.DescriptorRevision, response.Record.DescriptorRevision);
        Assert.Equal(
            hello.Record.Descriptor!.ToByteArray(),
            response.Record.Descriptor!.ToByteArray()
        );
        Assert.Equal(
            ZLinkServiceAdmissionDecision.Idempotent,
            ZLinkServiceAdmissionGuard.Evaluate(hello.Record, response.Command, response.Record)
        );

        using (
            var message = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    WireCommand.Admit,
                    MeshName,
                    endpoint,
                    17,
                    1,
                    new Dictionary<string, uint> { [MeshName] = 100 }
                )
            )
        )
            await peer.Send(localRid).Message(message).Async().EnsureAcceptedAsync();
        if (changeDescriptor)
        {
            var update = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Update, update.Command);
            Assert.Equal(2UL, update.Record.DescriptorRevision);
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, update.Record.RuntimeState);
        }
    }

    [Fact]
    public async Task DescriptorChangedBeforeAdmit_KeepsOriginalHelloAndPublishesUpdateAfterAdmit()
    {
        var scheduler = new GatedTaskScheduler();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            routedSubmitScheduler: scheduler
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"descriptor-peer-{suffix}");
        peer.SetRoutingId(peerRid);
        var endpoint = $"inproc://descriptor-peer-{suffix}";
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"descriptor-local-{suffix}"));
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        try
        {
            await scheduler.Queued.WaitAsync(ObservationTimeout);
            // The first HELLO is encoded, but its submission has not completed.
            Assert.Equal(1UL, node.Status().DescriptorRevision);
            node.PublishDraining();
            Assert.Equal(2UL, node.Status().DescriptorRevision);
            ManagementTurn(node);
        }
        finally
        {
            await scheduler.ReleaseAsync();
        }
        await CompleteSubmissions(node);
        var first = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, first.Command);
        Assert.Equal(1UL, first.Record.DescriptorRevision);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, first.Record.RuntimeState);

        // A completed send remains owned until admission/route termination. A
        // management turn must not re-encode it with the newer descriptor.
        ManagementTurn(node);
        await CompleteSubmissions(node);
        while (true)
        {
            using var received = Received.Create();
            if (!peer.Recv(received, RecvFlags.DontWait))
                break;
            Assert.Equal(first.Bytes, RawMeshPeerAdmission.ServiceHead(received.Parts).ToArray());
        }

        var admitBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Admit,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(admitBytes, out _, out var admit, out _)
        );
        var generation = await node._lane.RunAsync(() =>
            node._selectedRoutes.GenerationOf(peerRid)
        );
        Assert.NotEqual(0UL, generation);
        node.ProcessAdmission(peerRid, generation, WireCommand.Admit, admit, null);
        Assert.Equal(1U, node.Status().AdmittedPeerCount);
        await CompleteSubmissions(node);
        var update = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Update, update.Command);
        Assert.Equal(2UL, update.Record.DescriptorRevision);
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, update.Record.RuntimeState);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Admit_SubmitsUpdateOnlyForANewerLocalDescriptor(bool changeDescriptor)
    {
        var scheduler = new GatedTaskScheduler();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            routedSubmitScheduler: scheduler
        );
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"revision-peer-{suffix}");
        var endpoint = $"inproc://revision-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        node.SetRoutingId(RoutingId.From($"revision-local-{suffix}"));
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        try
        {
            await scheduler.Queued.WaitAsync(ObservationTimeout);
            if (changeDescriptor)
                node.PublishDraining();
            var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Admit,
                MeshName,
                endpoint,
                17,
                1,
                new Dictionary<string, uint> { [MeshName] = 100 }
            );
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var admit, out _)
            );
            using var poller = Systems.Zlink.Zlink.CreatePoller();
            poller.Add(peer, PollEventFlags.PollIn, 1);
            await scheduler.ReleaseNextAsync().WaitAsync(ObservationTimeout);
            await CompleteSubmissions(node);
            Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
            // Hold update submission until the admission turn has published its work.
            await node._lane.RunAsync(async ValueTask () =>
            {
                var generation = node._selectedRoutes.GenerationOf(peerRid);
                Assert.NotEqual(0UL, generation);
                node.ProcessAdmissionCore(peerRid, generation, WireCommand.Admit, admit, null);
                var count = await node._inboundOperationLane.RunAsync(() =>
                    node._inboundOperations.Count
                );
                Assert.Equal(changeDescriptor ? 1 : 0, count);
            });
            Assert.Equal(1U, node.Status().AdmittedPeerCount);
        }
        finally
        {
            await scheduler.ReleaseAsync();
        }
        await CompleteSubmissions(node);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task UnansweredHello_RetriesOnlyOnLivenessPeriodsUntilAdmit(
        bool receiveAdmit,
        bool admitDuringManagement
    )
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: time
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"cadence-peer-{suffix}");
        var endpoint = $"inproc://cadence-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"cadence-local-{suffix}"));
        node.Start();
        var intent = node.ConnectPeer(endpoint, peerRid);
        var first = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, first.Command);
        await CompleteSubmissions(node);
        node.PublishDraining();

        const int periods = 3;
        var submissions = 1;
        for (var period = 0; period < periods; period++)
        {
            time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval - TimeSpan.FromTicks(1));
            ManagementTurn(node);
            await CompleteSubmissions(node);
            AssertNoHello(peer);
            Assert.Equal(TimeSpan.FromTicks(time.GetTimestamp() + 1), ReadWaitDeadline(node));
            time.AdvanceMonotonic(TimeSpan.FromTicks(1));
            ManagementTurn(node);
            await CompleteSubmissions(node);
            var retry = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, retry.Command);
            Assert.Equal(first.Bytes, retry.Bytes);
            submissions++;
            ManagementTurn(node);
            await CompleteSubmissions(node);
            AssertNoHello(peer);
            Assert.True(ReadWaitDeadline(node) > TimeSpan.FromTicks(time.GetTimestamp()));
        }
        Assert.Equal(periods + 1, submissions);

        if (receiveAdmit)
        {
            var admitBytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Admit,
                MeshName,
                endpoint,
                17,
                1,
                new Dictionary<string, uint> { [MeshName] = 100 }
            );
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    admitBytes,
                    out _,
                    out var admit,
                    out _
                )
            );
            var generation = await node._lane.RunAsync(() =>
                node._selectedRoutes.GenerationOf(peerRid)
            );
            void Admit() =>
                node.ProcessAdmission(peerRid, generation, WireCommand.Admit, admit, null);
            if (admitDuringManagement)
            {
                var admitted = 0;
                node.SetPeerAdmissionSealGate(() =>
                {
                    // The gate is observed after the management turn collected its intents.
                    if (Interlocked.Exchange(ref admitted, 1) == 0)
                        Admit();
                    return false;
                });
                time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
                ManagementTurn(node);
            }
            else
                Admit();
            await CompleteSubmissions(node);
            Assert.Equal(WireCommand.Update, ReceiveAdmission(peer, poller).Command);
        }
        else
        {
            node.RemovePeerConnection(intent);
            using var routeEndBound = new CancellationTokenSource(ObservationTimeout);
            while (node.ObservePeerRoute(peerRid).SelectedGeneration != 0)
            {
                routeEndBound.Token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }
        Assert.Equal(-1, node._admissionActivityTicks);
        for (var period = 0; period < periods; period++)
        {
            // The admitted peer keeps sending, so its liveness does not expire in these periods.
            if (receiveAdmit)
                await node._lane.RunAsync(() =>
                    node._peersByRid[peerRid].Liveness!.RecordReceived()
                );
            time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
            ManagementTurn(node);
            await CompleteSubmissions(node);
            AssertNoHello(peer);
            Assert.True(ReadWaitDeadline(node) > TimeSpan.FromTicks(time.GetTimestamp()));
        }
        Assert.Equal(receiveAdmit ? 1U : 0U, node.Status().AdmittedPeerCount);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Reject_ClearsAdmissionAndRetriesHelloUntilReadmitted(
        bool admitted,
        bool knownRoutingId
    )
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: time
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"reject-peer-{suffix}");
        var endpoint = $"inproc://reject-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.AddChannel(MeshName);
        node.SetRoutingId(RoutingId.From($"reject-local-{suffix}"));
        node.Start();
        var intent = node.ConnectPeer(endpoint, knownRoutingId ? peerRid : null);
        var firstHello = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, firstHello.Command);
        await CompleteSubmissions(node);
        var generation = node.ObservePeerRoute(peerRid).SelectedGeneration;
        var bytes = ZLinkServiceWireCodec.EncodeRouteAdmission(
            WireCommand.Hello,
            MeshName,
            endpoint,
            17,
            1,
            new Dictionary<string, uint> { [MeshName] = 100 }
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(bytes, out _, out var descriptor, out _)
        );
        node.ProcessAdmission(
            peerRid,
            generation,
            WireCommand.Hello,
            descriptor,
            node._socket!.Send(peerRid)
        );
        await CompleteSubmissions(node);
        Assert.Equal(WireCommand.Admit, ReceiveAdmission(peer, poller).Command);
        if (admitted)
            node.ProcessAdmission(peerRid, generation, WireCommand.Admit, descriptor, null);
        Assert.Equal(admitted, node.ObservePeerRoute(peerRid).ReadyGeneration != 0);
        Assert.Equal(
            admitted,
            await node._lane.RunAsync(() => node._peersByRid[peerRid].Liveness is not null)
        );

        var reject = new Pb.ServiceRecord
        {
            Reject = new() { Reason = Pb.RejectReason.RuntimeNotServing },
        }.ToByteArray();
        Assert.False(ProcessReject(node, peerRid, generation, reject[..^1]));
        Assert.False(ProcessReject(node, peerRid, generation, reject, extraPart: true));
        Assert.Equal(admitted, node.ObservePeerRoute(peerRid).ReadyGeneration != 0);
        Assert.True(ProcessReject(node, peerRid, generation + 1, reject));
        Assert.Equal(admitted, node.ObservePeerRoute(peerRid).ReadyGeneration != 0);
        Assert.True(ProcessReject(node, peerRid, generation, reject));
        Assert.Equal(0UL, node.ObservePeerRoute(peerRid).ReadyGeneration);
        await node._lane.RunAsync(() =>
        {
            var current = node._peersByRid[peerRid];
            Assert.False(current.Admitted);
            Assert.Null(current.Liveness);
            Assert.Equal(MeshPeerState.Connecting, current.State);
            Assert.Equal(generation, current.RouteGeneration);
        });
        Assert.Equal(generation, node.ObservePeerRoute(peerRid).SelectedGeneration);
        Assert.Equal(intent, Assert.Single(node.Peers()).ConnectionIntentId);
        Assert.Single(peer.RoutesSnapshot());
        // An already pending exchange keeps its cadence. An admitted route starts
        // the ordinary unanswered-HELLO exchange again on the management turn.
        ManagementTurn(node);
        await CompleteSubmissions(node);
        if (admitted)
            Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        else
            AssertNoHello(peer);
        time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval - TimeSpan.FromTicks(1));
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        ManagementTurn(node);
        await CompleteSubmissions(node);
        var retry = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, retry.Command);
        if (!admitted)
            Assert.Equal(firstHello.Bytes, retry.Bytes);
        // Repeated REJECT is idempotent and does not restart the existing cadence.
        Assert.True(ProcessReject(node, peerRid, generation, reject));
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
        node.ProcessAdmission(peerRid, generation, WireCommand.Admit, descriptor, null);
        Assert.Equal(generation, node.ObservePeerRoute(peerRid).ReadyGeneration);
        time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
        Assert.Equal(0, time.ActiveTimerCount);
        // Removing the original intent still works after rejection and recovery.
        node.RemovePeerConnection(intent);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reject_InboundRouteRetainsPeerWithoutCreatingConnectionIntent(bool hasPeer)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var rid = RoutingId.From("reject-inbound");
        var current = new ZLinkMeshPeer(1)
        {
            RoutingId = rid,
            PhysicalRoutingId = rid,
            RouteGeneration = 7,
            State = MeshPeerState.Admitted,
            Admitted = true,
            Liveness = new ZLinkServiceLiveness(Stopwatch.GetTimestamp()),
        };
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        if (hasPeer)
            peers.Add(rid, current);
        await using var node = new ZLinkManagedMeshNode(context, MeshName, peersByRid: peers);
        var reject = new Pb.ServiceRecord
        {
            Reject = new() { Reason = Pb.RejectReason.RuntimeNotServing },
        }.ToByteArray();
        Assert.True(ProcessReject(node, rid, 7, reject));
        await node._lane.RunAsync(() =>
        {
            Assert.Equal(hasPeer ? 1 : 0, peers.Count);
            if (hasPeer)
            {
                Assert.Same(current, peers[rid]);
                Assert.False(current.Admitted);
                Assert.Null(current.Liveness);
                Assert.Equal(MeshPeerState.Connecting, current.State);
                Assert.Equal(7UL, current.RouteGeneration);
            }
        });
        Assert.Equal(hasPeer ? 1 : 0, node.Peers().Length);
    }

    [Fact]
    public async Task AdmitWithNewerRevisionBeforeItsUpdate_MakesPeerReady()
    {
        var sourceSubmissions = new GatedTaskScheduler();
        var receiverSubmissions = new GatedTaskScheduler();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(
            context,
            MeshName,
            routedSubmitScheduler: sourceSubmissions
        );
        await using var receiver = new ZLinkManagedMeshNode(
            context,
            MeshName,
            routedSubmitScheduler: receiverSubmissions
        );
        using var monitor = receiver.OpenMonitor();
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"newer-source-{suffix}");
        var receiverRid = RoutingId.From($"newer-receiver-{suffix}");
        var receiverEndpoint = $"inproc://newer-receiver-{suffix}";
        source.SetRoutingId(sourceRid);
        source.SetBind($"inproc://newer-source-{suffix}");
        source.AddChannel(MeshName);
        receiver.SetRoutingId(receiverRid);
        receiver.SetBind(receiverEndpoint);
        receiver.Start();
        source.Start();
        try
        {
            var revision = source.Status().DescriptorRevision;
            source.ConnectPeer(receiverEndpoint, receiverRid);
            await sourceSubmissions.Queued.WaitAsync(ObservationTimeout);
            await sourceSubmissions.ReleaseNextAsync();
            // The receiver admits the source's HELLO while its own HELLO stays queued.
            await receiverSubmissions.Queued.WaitAsync(ObservationTimeout);
            await WaitForReadyPeer(source, receiverRid, 0);

            // The new revision is current, but its UPDATE stays queued. The
            // receiver's HELLO is answered with an ADMIT that carries it.
            source.PublishDraining();
            await receiverSubmissions.ReleaseAsync();
            var admitted = await WaitForReadyPeer(receiver, sourceRid, revision + 1);
            Assert.Equal(MeshPeerState.Draining, admitted.Peer.State);

            // The late UPDATE repeats the admitted revision; the next one still applies.
            source.SetChannelWeight(MeshName, 50);
            await sourceSubmissions.ReleaseAsync();
            var updated = await WaitForReadyPeer(receiver, sourceRid, revision + 2);
            Assert.Equal(admitted.Generation, updated.Generation);
            Assert.Equal(0UL, monitor.Status().PeerRejected);
            Assert.Equal(0UL, monitor.Status().ProtocolErrors);
        }
        finally
        {
            receiverSubmissions.Release();
            sourceSubmissions.Release();
        }
    }

    [Theory]
    [InlineData((byte)WireCommand.Hello)]
    [InlineData((byte)WireCommand.Admit)]
    public async Task NewerRevisionOnReadyRoute_UpdatesPeerWithoutLosingReadiness(byte command)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var monitor = node.OpenMonitor();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"ready-peer-{suffix}");
        var localRid = RoutingId.From($"ready-local-{suffix}");
        var endpoint = $"inproc://ready-peer-{suffix}";
        peer.SetRoutingId(peerRid);
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(localRid);
        node.Start();
        node.ConnectPeer(endpoint, peerRid);
        Assert.Equal(WireCommand.Hello, ReceiveAdmission(peer, poller).Command);
        await CompleteSubmissions(node);

        async Task Send(WireCommand sent, ulong revision, uint weight)
        {
            using var message = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    sent,
                    MeshName,
                    endpoint,
                    17,
                    revision,
                    new Dictionary<string, uint> { [MeshName] = weight }
                )
            );
            await peer.Send(localRid).Message(message).Async().EnsureAcceptedAsync();
        }

        await Send(WireCommand.Admit, 1, 100);
        var ready = await WaitForReadyPeer(node, peerRid, 1);
        await Send((WireCommand)command, 2, 0);
        var changed = await WaitForReadyPeer(node, peerRid, 2);
        Assert.Equal(ready.Generation, changed.Generation);
        if ((WireCommand)command == WireCommand.Hello)
        {
            // A HELLO that was retried before the first ADMIT arrived can come first.
            var response = ReceiveAdmission(peer, poller);
            while (response.Command == WireCommand.Hello)
                response = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Admit, response.Command);
        }

        // A late UPDATE with the same revision leaves the peer as it is.
        await Send(WireCommand.Update, 2, 0);
        await Send(WireCommand.Update, 3, 100);
        var updated = await WaitForReadyPeer(node, peerRid, 3);
        Assert.Equal(ready.Generation, updated.Generation);
        // One admission and two newer descriptors; the repeated one is silent.
        Assert.Equal(3UL, monitor.Status().PeerAdmitted);
        Assert.Equal(0UL, monitor.Status().PeerRejected);
        Assert.Equal(0UL, monitor.Status().ProtocolErrors);
    }

    private static async Task<(MeshNodePeer Peer, ulong Generation)> WaitForReadyPeer(
        ZLinkManagedMeshNode node,
        RoutingId peerRid,
        ulong revision
    )
    {
        while (true)
        {
            var route = node.ObservePeerRoute(peerRid);
            foreach (var peer in node.Peers())
                if (
                    route.ReadyGeneration != 0
                    && peer.RoutingId == peerRid
                    && peer.DescriptorRevision >= revision
                )
                    return (peer, route.ReadyGeneration);
            await route.Changed.WaitAsync(ObservationTimeout);
        }
    }

    private static bool ProcessReject(
        ZLinkManagedMeshNode node,
        RoutingId peerRid,
        ulong generation,
        byte[] head,
        bool extraPart = false
    )
    {
        using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head);
        if (
            !ZLinkServiceWireCodec.TryDecodeWireRecord(
                extraPart ? [message, message] : [message],
                out var wire,
                out _,
                out _
            )
        )
            return false;
        return node.ProcessInfrastructureControl(
            peerRid,
            generation,
            17,
            () => throw new Xunit.Sdk.XunitException("REJECT must not capture a reply."),
            () => throw new Xunit.Sdk.XunitException("REJECT must not capture a send."),
            wire,
            default
        );
    }

    private static TimeSpan ReadWaitDeadline(ZLinkManagedMeshNode node) =>
        node.ReadOperationWaitDeadline();

    private static void AssertNoHello(IRouterSocket peer)
    {
        using var received = Received.Create();
        while (peer.Recv(received, RecvFlags.DontWait))
        {
            if (
                ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    RawMeshPeerAdmission.ServiceHead(received.Parts),
                    out var command,
                    out _,
                    out _
                )
            )
                Assert.NotEqual(WireCommand.Hello, command);
        }
    }

    private static void ManagementTurn(ZLinkManagedMeshNode node) =>
        node.ProcessInfrastructure(node._deadlineTimeProvider.GetTimestamp());

    private static async Task CompleteSubmissions(ZLinkManagedMeshNode node)
    {
        var tasks = await node._inboundOperationLane.RunAsync(() =>
            node._inboundOperations.ToArray()
        );
        await Task.WhenAll(tasks).WaitAsync(ObservationTimeout);
    }

    private static (
        WireCommand Command,
        ZLinkServiceWireCodec.AdmissionRecord Record,
        byte[] Bytes
    ) ReceiveAdmission(IRouterSocket peer, IPoller poller)
    {
        var events = new PollEvent[1];
        var started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(started) < ObservationTimeout)
        {
            var remaining = ObservationTimeout - Stopwatch.GetElapsedTime(started);
            if (remaining <= TimeSpan.Zero || poller.Wait(events, remaining) == 0)
                break;
            using var received = Received.Create();
            if (
                peer.Recv(received, RecvFlags.DontWait)
                && ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                    RawMeshPeerAdmission.ServiceHead(received.Parts),
                    out var command,
                    out var record,
                    out _
                )
            )
                return (
                    command,
                    record,
                    RawMeshPeerAdmission.ServiceHead(received.Parts).ToArray()
                );
        }
        throw new Xunit.Sdk.XunitException(
            "No admission descriptor was submitted within the observation bound."
        );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UnansweredHello_ReconnectPreservesObservedEpochCadence(bool knownRoutingId)
    {
        var time = new ControllableTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var peer = context.CreateRouterSocket();
        await using var node = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: time
        );
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        using var releaseOwner = new ManualResetEventSlim();
        var suffix = Guid.NewGuid().ToString("N");
        var peerRid = RoutingId.From($"hello-peer-{suffix}");
        peer.SetRoutingId(peerRid);
        var endpoint = $"inproc://hello-peer-{suffix}";
        peer.Bind(endpoint);
        poller.Add(peer, PollEventFlags.PollIn, 1);
        node.SetRoutingId(RoutingId.From($"hello-local-{suffix}"));
        node.SetBind($"inproc://hello-local-{suffix}");
        node.AddChannel(MeshName);
        node.Start();
        var intent = node.ConnectPeer(endpoint, knownRoutingId ? peerRid : null);
        var first = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, first.Command);
        await CompleteSubmissions(node);
        var route = Assert.Single(peer.RoutesSnapshot());
        var observed = node.ObservePeerRoute(peerRid).SelectedGeneration;
        Assert.NotEqual(0UL, observed);
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);

        var ownerHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var held = 0;
        node.SetPeerAdmissionSealGate(() =>
        {
            if (Interlocked.Exchange(ref held, 1) == 0)
            {
                ownerHeld.TrySetResult();
                releaseOwner.Wait();
            }
            return false;
        });
        node.SignalReceiveOwner();
        try
        {
            await ownerHeld.Task.WaitAsync(ObservationTimeout);
            node.RemovePeerConnection(intent);
            node.ConnectPeer(endpoint, knownRoutingId ? peerRid : null);
            // Core selects the replacement before its sole observer resumes.
            // The submitted HELLO still uses the observed epoch's descriptor.
            ManagementTurn(node);
            await CompleteSubmissions(node);
            var beforeObservation = ReceiveAdmission(peer, poller);
            Assert.Equal(WireCommand.Hello, beforeObservation.Command);
            Assert.Equal(first.Bytes, beforeObservation.Bytes);
            Assert.Equal(observed, node.ObservePeerRoute(peerRid).SelectedGeneration);
            Assert.NotEqual(
                route.RouteGeneration,
                Assert.Single(peer.RoutesSnapshot()).RouteGeneration
            );
            node.PublishDraining();
        }
        finally
        {
            releaseOwner.Set();
        }
        var replacement = ReceiveAdmission(peer, poller);
        Assert.Equal(WireCommand.Hello, replacement.Command);
        Assert.NotEqual(observed, node.ObservePeerRoute(peerRid).SelectedGeneration);
        Assert.Equal(first.Record.DescriptorRevision + 1, replacement.Record.DescriptorRevision);
        await CompleteSubmissions(node);
        for (var rotation = 0; rotation < 64; rotation++)
            ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
        time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval - TimeSpan.FromTicks(1));
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        ManagementTurn(node);
        await CompleteSubmissions(node);
        Assert.Equal(replacement.Bytes, ReceiveAdmission(peer, poller).Bytes);
        ManagementTurn(node);
        await CompleteSubmissions(node);
        AssertNoHello(peer);
    }
}
