using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SubmitAdmissionRuntimeTests : IAsyncLifetime
{
    private readonly Zlink.Framework.Runtime.Execution.ZLinkStateLane _deadlineLane = new();
    private ZLinkRequestDeadlineIndex? _deadlines;
    private ZLinkRequestDeadlineIndex Deadlines => _deadlines ??= new(_deadlineLane);

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        if (_deadlines is not null)
            await _deadlines.DisposeAsync();
        await _deadlineLane.DisposeAsync();
    }

    public static async Task<double[]> MeasureBackpressuredSubmission(int iterations)
    {
        using var process = System.Diagnostics.Process.GetCurrentProcess();
        var cpu = process.TotalProcessorTime;
        var gc0 = GC.CollectionCount(0);
        var gc1 = GC.CollectionCount(1);
        var gc2 = GC.CollectionCount(2);
        long ticks = 0,
            bytes = 0;
        for (var index = 0; index < iterations; index++)
        {
            using var pair = new AdmissionPair();
            using var fillCancellation = new CancellationTokenSource();
            Task? fillAdmission = null;
            for (var sequence = 0; sequence < 32; sequence++)
            {
                using var filler = Message.From(AdmissionPair.Payload(sequence));
                var submission = pair.Client.Send().Message(filler).Async(fillCancellation.Token);
                if (submission.Result == SubmitResult.Backpressured)
                {
                    fillAdmission = submission.Admitted;
                    break;
                }
            }
            try
            {
                using var cancellation = new CancellationTokenSource();
                using var payload = Message.From(AdmissionPair.Payload(100));
                var operation = new CountingRequestSubmitOperation(
                    pair.Client.Request().Message(payload).Timeout(TimeSpan.FromSeconds(5))
                );
                var allocated = GC.GetAllocatedBytesForCurrentThread();
                var started = System.Diagnostics.Stopwatch.GetTimestamp();
                var pending = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                    operation,
                    TimeSpan.FromSeconds(5),
                    cancellation.Token
                );
                ticks += System.Diagnostics.Stopwatch.GetTimestamp() - started;
                bytes +=
                    GC.GetAllocatedBytesForCurrentThread() - allocated - operation.AllocatedBytes;
                if (operation.LastSubmission.Result != SubmitResult.Backpressured)
                    throw new InvalidOperationException(
                        "The native request was not backpressured."
                    );
                cancellation.Cancel();
                try
                {
                    ZLinkMessageParts.DisposeAll(await pending.ConfigureAwait(false));
                    throw new InvalidOperationException(
                        "A blocked canceled request completed successfully."
                    );
                }
                catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }
            }
            finally
            {
                fillCancellation.Cancel();
                if (fillAdmission is not null)
                {
                    try
                    {
                        await fillAdmission.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                        when (fillCancellation.IsCancellationRequested) { }
                }
            }
        }
        return
        [
            ticks * 1_000_000_000.0 / System.Diagnostics.Stopwatch.Frequency / iterations,
            (double)bytes / iterations,
            (process.TotalProcessorTime - cpu).TotalMilliseconds,
            GC.CollectionCount(0) - gc0,
            GC.CollectionCount(1) - gc1,
            GC.CollectionCount(2) - gc2,
        ];
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, false)]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, true)]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, false)]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, true)]
    public async Task NativeCompletion_PreservesTypedAdmissionFailure(
        ZlinkSubmitException.ErrorCode code,
        bool awaited
    )
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        var expected = new ZlinkSubmitException(code);
        using var socket = new RefusedRequestSocket(context, expected);
        await using var node = new ZLinkManagedMeshNode(
            context,
            "typed-completion",
            directRequestSocket: socket
        );
        MeshReceiveRecord? terminal = null;
        node.SetCompletionHandlerCore(
            (record, parts) =>
            {
                Assert.Empty(parts);
                terminal = record;
                return true;
            }
        );
        var target = RoutingId.From("peer");
        var peers = node._peersByRid;
        peers.Add(
            target,
            new ZLinkMeshPeer(1)
            {
                RoutingId = target,
                PhysicalRoutingId = target,
                RouteGeneration = 1,
                Admitted = true,
                State = MeshPeerState.Admitted,
            }
        );
        node._selectedRoutes.Apply([new RouterRoute(target, 1)]);
        node._channelSelection.PrepareRouterTargets(peers);
        // Capture the original caller task before the dispatcher clears its receiver.
        var callerTask = node.CreateOperation(
            MeshOperationKind.ActorRequest,
            node.AllocateOperationId(),
            out _,
            out var pending,
            awaited,
            TimeSpan.FromSeconds(5)
        );
#if DEBUG
        var disposed = 0;
        ZLinkMessageParts.DisposingObserver.Value = _ => Interlocked.Increment(ref disposed);
#endif
        try
        {
            await node.CompleteNativeDurableRequestAsync(
                target,
                0UL,
                pending,
                new Message[] { Message.From("request") },
                (_, _, _) =>
                    throw new Xunit.Sdk.XunitException("Rejected submission completed as a reply."),
                default,
                null,
                null
            );
#if DEBUG
            Assert.Equal(1, disposed);
#endif
        }
        finally
        {
#if DEBUG
            ZLinkMessageParts.DisposingObserver.Value = null;
#endif
        }
        if (awaited)
        {
            var task = callerTask!;
            var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(() => task);
            Assert.Same(expected, failure);
            Assert.Null(terminal);
            var callbacks = 0;
            await node.DeliverRequestCompletionAsync(
                task,
                (_, parts) =>
                {
                    callbacks++;
                    Assert.Empty(parts);
                }
            );
            Assert.Equal(1, callbacks);
        }
        else
        {
            Assert.True(terminal.HasValue);
            Assert.Same(expected, terminal.Value.SubmitFailure);
        }
        Assert.Equal(1, socket.Submissions);
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured)]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected)]
    public async Task NativeRequest_PreservesTypedAdmissionFailure(
        ZlinkSubmitException.ErrorCode code
    )
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        var expected = new ZlinkSubmitException(code);
        using var socket = new RefusedRequestSocket(context, expected);
        await using var node = new ZLinkManagedMeshNode(
            context,
            "typed-admission",
            directRequestSocket: socket
        );
        // Access only Framework state. The socket double implements the public
        // binding contracts and never accesses binding implementation details.
        using var payload = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, "request"u8);
        var request = node.RequestDirectWireAsync(
            RoutingId.From("peer"),
            new[] { payload },
            TimeSpan.FromSeconds(5),
            default
        );
        var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(() => request.AsTask());
        Assert.Same(expected, failure);
        Assert.Equal(1, socket.Submissions);
        Assert.True(MessageTestAssertions.IsDisposed(socket.Payload!));
    }

    private sealed class RefusedRequestSocket(IContext context, ZlinkSubmitException failure)
        : IRouterSocket,
            RequestOperation,
            RequestSubmitOperation
    {
        private IRouterSocket? _inner = context.CreateRouterSocket();
        internal Message? Payload { get; private set; }
        internal int Submissions { get; private set; }

        public RequestOperation Request(RoutingId peerRid) => this;

        public RequestSubmitOperation Message(Message message)
        {
            Payload = message;
            return this;
        }

        public RequestSubmitOperation Timeout(TimeSpan timeout) => this;

        public IReadOnlyList<Message> Submit() => throw new NotSupportedException();

        public RequestSubmission Async(CancellationToken cancellationToken = default)
        {
            Submissions++;
            throw failure;
        }

        public RouterSocketOptions Options =>
            Volatile.Read(ref _inner)?.Options
            ?? throw new ObjectDisposedException(nameof(RefusedRequestSocket));
        CommonSocketOptions ISocket.Options => Options;

        public void Bind(string address) => throw new NotSupportedException();

        public void Unbind(string address) => throw new NotSupportedException();

        public void Connect(string address) => throw new NotSupportedException();

        public void Disconnect(string address) => throw new NotSupportedException();

        public void DisconnectRid(RoutingId routingId) => throw new NotSupportedException();

        public IReadOnlyList<ConnectionAttempt> ConnectionAttemptsSnapshot() =>
            throw new NotSupportedException();

        public void SetRoutingId(RoutingId routingId) => throw new NotSupportedException();

        public RoutingId GetRoutingId() => throw new NotSupportedException();

        public SendOperation Send(RoutingId routingId) => throw new NotSupportedException();

        public ReplyOperation Reply(RoutingId rid, ReplyToken replyToken) =>
            throw new NotSupportedException();

        public IReadOnlyList<RouterRoute> RoutesSnapshot() => throw new NotSupportedException();

        public bool Recv(Received result, RecvFlags flags = RecvFlags.None) =>
            throw new NotSupportedException();

        public ISocketMonitor MonitorOpen(SocketEvent events = SocketEvent.All) =>
            throw new NotSupportedException();

        public ISocketMonitor MonitorOpen(SocketEvent events, ulong monitorHwmBytes) =>
            throw new NotSupportedException();

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert = false) =>
            throw new NotSupportedException();

        public void SetTlsClient(string caCertPath, string hostname, bool trustSystem = false) =>
            throw new NotSupportedException();

        public void SetReceiveFlowState(ReceiveFlowState state) =>
            throw new NotSupportedException();

        public void Close() => TakeInner()?.Close();

        public void Dispose() => TakeInner()?.Dispose();

        public ValueTask DisposeAsync() => TakeInner()?.DisposeAsync() ?? ValueTask.CompletedTask;

        private IRouterSocket? TakeInner() => Interlocked.Exchange(ref _inner, null);
    }

    [Fact]
    public void OkSubmission_DoesNotReadAdmissionOrAllocateACompletion()
    {
        // The default public value has Result=Ok and no admission task. This
        // isolates the snapshot decision without accessing binding internals.
        SendSubmission submission = default;
        Assert.Equal(SubmitResult.Ok, submission.Result);
        Assert.Same(Task.CompletedTask, submission.EnsureAcceptedAsync());

        Assert.Equal(
            0,
            PerCallAllocation.MinWindow(() => _ = submission.EnsureAcceptedAsync(), 10_000)
        );
    }

    [Fact]
    public async Task RequestSubmissionOutcome_SubmitsOnceAndReturnsOneTerminal()
    {
        using var pair = new AdmissionPair();
        using var requestPart = Message.From("request-once");
        using var replyPart = Message.From("reply-once");
        var operation = new CountingRequestSubmitOperation(
            pair.Client.Request().Message(requestPart).Timeout(TimeSpan.FromSeconds(5))
        );

        // Measure only the Framework submission adapter. The public binding's
        // allocations are counted separately inside Async on the same thread.
        // One submission is one call, so earlier submissions on fresh pairs supply the
        // other samples, 32 per window, and a one-time runtime allocation cannot decide the result.
        var samples = new List<long>();
        for (var round = 0; round < 255; round++)
            if (await SampleFrameworkSubmissionAsync() is { } sample)
                samples.Add(sample);

        using var cancellation = new CancellationTokenSource();
        var (requestResult, completion, mainAllocated) = SubmitMeasured(
            operation,
            cancellation.Token
        );
        if (mainAllocated is { } main)
            samples.Add(main);
        Assert.Equal(1, operation.SubmissionCount);
        Assert.Equal(SubmitResult.Ok, operation.LastSubmission.Result);
        Assert.Equal(0, PerCallAllocation.MinWindow(samples));
        Assert.Equal(cancellation.Token, operation.SubmissionToken);
        Assert.Same(operation.LastSubmission.Reply, completion);
        Assert.True(requestResult.Admitted.IsCompletedSuccessfully);
        Assert.False(requestResult.Reply.IsCompleted);
        using var received = Received.Create();
        Assert.True(pair.Server.Recv(received));
        Assert.Equal("request-once", received.SinglePartOrThrow().GetString());
        received.Reply().Message(replyPart).Submit();
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    pair.DrainCompletions();
                    return requestResult.Reply.IsCompleted;
                },
                TimeSpan.FromSeconds(5)
            )
        );

        var terminal = await requestResult;
        try
        {
            Assert.Equal("reply-once", Assert.Single(terminal).GetString());
        }
        finally
        {
            foreach (var part in terminal)
                part.Dispose();
        }
        Assert.Equal(1, operation.SubmissionCount);

        using var extra = Received.Create();
        Assert.False(pair.Server.Recv(extra, RecvFlags.DontWait));
    }

    // Allocation of the Framework submission adapter for one request, or null when a GC
    // pause overlapped the call.
    private static (
        ZLinkRequest<IReadOnlyList<Message>> Request,
        Task<IReadOnlyList<Message>>? Completion,
        long? Allocated
    ) SubmitMeasured(CountingRequestSubmitOperation operation, CancellationToken token)
    {
        long? allocated = null;
        Task<IReadOnlyList<Message>>? completion = null;
        var request = ZLinkRequestAdmission.Run<IReadOnlyList<Message>>(admission =>
        {
            var pause = GC.GetTotalPauseDuration();
            var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            completion = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                operation,
                TimeSpan.FromSeconds(5),
                token,
                requestAdmission: admission
            );
            var bytes =
                GC.GetAllocatedBytesForCurrentThread() - allocatedBefore - operation.AllocatedBytes;
            if (GC.GetTotalPauseDuration() == pause)
                allocated = bytes;
            return new ValueTask<IReadOnlyList<Message>>(completion!);
        });
        return (request, completion, allocated);
    }

    private static async Task<long?> SampleFrameworkSubmissionAsync()
    {
        using var pair = new AdmissionPair();
        using var requestPart = Message.From("request-sample");
        var operation = new CountingRequestSubmitOperation(
            pair.Client.Request().Message(requestPart).Timeout(TimeSpan.FromSeconds(5))
        );
        using var cancellation = new CancellationTokenSource();
        var (request, _, allocated) = SubmitMeasured(operation, cancellation.Token);
        cancellation.Cancel();
        try
        {
            ZLinkMessageParts.DisposeAll(await request.Reply.ConfigureAwait(false));
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }
        return allocated;
    }

    [Fact]
    public async Task ImmediateRequestSubmissionError_FailsPublicAdmissionAndReplyTogether()
    {
        var expected = new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        var requiresAdmission = true;
        var request = ZLinkRequestAdmission.Run<int>(admission =>
        {
            requiresAdmission = ZLinkBindingSubmissionOutcome.RequiresAdmission(
                SubmitResult.NotConnected,
                admission
            );
            return new ValueTask<int>(Task.FromException<int>(expected));
        });

        Assert.False(requiresAdmission);
        var replyFailure = await Assert.ThrowsAsync<ZlinkSubmitException>(() => request.AsTask());
        var admissionFailure = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
            request.Admitted.AsTask()
        );
        Assert.Same(expected, replyFailure);
        Assert.Same(replyFailure, admissionFailure);
    }

    [Fact]
    public async Task BackpressuredSend_StopsTheProducerUntilBindingAdmissionAndDeliversOnce()
    {
        using var pair = new AdmissionPair();
        const int recordCount = 32;
        var attempts = 0;
        SendSubmission blocked = default;
        var producer = ProduceAsync();

        Assert.False(producer.IsCompleted);
        Assert.InRange(attempts, 2, recordCount - 1);
        Assert.Equal(SubmitResult.Backpressured, blocked.Result);

        Assert.False(blocked.Admitted.IsCompleted);

        await Task.Delay(TimeSpan.FromMilliseconds(3100));
        Assert.False(producer.IsCompleted);
        // Receiving releases Core capacity. Only the binding can resubmit the
        // blocked record; the producer resumes with the next sequence number.
        for (var sequence = 0; sequence < recordCount; sequence++)
        {
            using var received = Received.Create();
            Assert.True(await pair.WaitForReceiveAsync());
            Assert.True(pair.Server.Recv(received));
            pair.DrainCompletions();
            Assert.Equal(AdmissionPair.Payload(sequence), received.SinglePartOrThrow().ToArray());
        }
        await producer.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(recordCount, attempts);
        using var extra = Received.Create();
        Assert.False(pair.Server.Recv(extra, RecvFlags.DontWait));

        async Task ProduceAsync()
        {
            for (var sequence = 0; sequence < recordCount; sequence++)
            {
                using var payload = Message.From(AdmissionPair.Payload(sequence));
                var submission = pair.Client.Send().Message(payload).Async();
                attempts++;
                if (submission.Result == SubmitResult.Backpressured)
                    blocked = submission;
                await submission.EnsureAcceptedAsync();
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BackpressuredRequestBudget_ExpiresAndDisposesLateReply(
        bool admitBeforeDeadline
    )
    {
        using var pair = new AdmissionPair();
        SendSubmission blocked = default;
        var fillerCount = 0;
        for (var sequence = 0; sequence < 32; sequence++)
        {
            using var filler = Message.From(AdmissionPair.Payload(sequence));
            blocked = pair.Client.Send().Message(filler).Async();
            fillerCount++;
            if (blocked.Result == SubmitResult.Backpressured)
                break;
        }
        Assert.Equal(SubmitResult.Backpressured, blocked.Result);
        using var request = Message.From(AdmissionPair.Payload(100));
        var wire = ZLinkManagedMeshNode.CreateApplicationWire(
            WireCommand.NodeRequest,
            1,
            null,
            [request],
            default
        );
        var operation = new CountingRequestSubmitOperation(
            pair.Client.Request().Messages(wire).Timeout(TimeSpan.FromSeconds(5))
        );
        var requestResult = StartPublicRequest(operation, TimeSpan.FromMilliseconds(100));
        var completion = requestResult.AsTask();
        Assert.False(requestResult.Admitted.IsCompleted);
        Assert.Equal(SubmitResult.Backpressured, operation.LastSubmission.Result);
        if (admitBeforeDeadline)
            await RecoverCapacityAsync();
        if (admitBeforeDeadline)
            await requestResult.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
        var failure = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            completion.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, failure.Result);
        if (!admitBeforeDeadline)
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<ZlinkRequestException>(() =>
                    requestResult.Admitted.AsTask()
                )
            );
        Assert.Equal(1, operation.SubmissionCount);

        if (!admitBeforeDeadline)
        {
            // Expiring before outbound admission withdraws the pending submission from binding.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                operation.LastSubmission.Admitted.WaitAsync(TimeSpan.FromSeconds(2))
            );
            for (var sequence = 0; sequence < fillerCount; sequence++)
            {
                using var filler = Received.Create();
                Assert.True(pair.Server.Recv(filler));
                Assert.Equal(AdmissionPair.Payload(sequence), filler.SinglePartOrThrow().ToArray());
                pair.DrainCompletions();
            }
            await Task.Delay(50);
            pair.DrainCompletions();
            using var unexpected = Received.Create();
            Assert.False(
                pair.Server.Recv(unexpected, RecvFlags.DontWait),
                "Expired backpressured request must not be transmitted after capacity recovers."
            );
            Assert.Equal(1, operation.SubmissionCount);
            return;
        }

        // Once admitted before the deadline, ending the caller wait keeps binding's Reply intact
        // so late replies are still received and disposed by the existing completion owner.
        using var received = Received.Create();
        Assert.True(pair.Server.Recv(received));
        Assert.Single(received.Parts);
        Assert.True(
            ZLinkRecordCodec.TryRead(received.Parts, ZLinkRecordKind.Service, out var record)
        );
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(record, out var payloadView)
        );
        Assert.Equal(AdmissionPair.Payload(100), payloadView.GetSpan(0).ToArray());
        using var reply = Message.From("late-reply");
        received.Reply().Message(reply).Submit();
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    pair.DrainCompletions();
                    return operation.LastSubmission.Reply.IsCompleted;
                },
                TimeSpan.FromSeconds(2)
            )
        );
        var lateReply = Assert.Single(await operation.LastSubmission.Reply);
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(lateReply),
                TimeSpan.FromSeconds(2)
            ),
            "The late reply must be disposed by the existing request completion owner."
        );
        Assert.Equal(1, operation.SubmissionCount);

        async Task RecoverCapacityAsync()
        {
            for (var sequence = 0; sequence < fillerCount; sequence++)
            {
                using var filler = Received.Create();
                Assert.True(pair.Server.Recv(filler));
                Assert.Equal(AdmissionPair.Payload(sequence), filler.SinglePartOrThrow().ToArray());
                pair.DrainCompletions();
            }
            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                    {
                        pair.DrainCompletions();
                        return operation.LastSubmission.Admitted.IsCompleted;
                    },
                    TimeSpan.FromSeconds(2)
                )
            );
            await operation.LastSubmission.Admitted;
            if (admitBeforeDeadline)
                Assert.False(completion.IsCompleted);
        }
    }

    [Fact]
    public async Task BackpressuredSend_PreservesBindingCancellation()
    {
        using var pair = new AdmissionPair();
        using var cancellation = new CancellationTokenSource();
        for (var sequence = 0; sequence < 32; sequence++)
        {
            using var payload = Message.From(AdmissionPair.Payload(sequence));
            var submission = pair.Client.Send().Message(payload).Async(cancellation.Token);
            var admission = submission.EnsureAcceptedAsync();
            if (submission.Result == SubmitResult.Ok)
            {
                Assert.True(admission.IsCompletedSuccessfully);
                continue;
            }

            Assert.False(admission.IsCompleted);
            cancellation.Cancel();
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                admission.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(cancellation.Token, error.CancellationToken);
            return;
        }
        Assert.Fail("The undrained native queue did not apply backpressure.");
    }

    [Fact]
    public async Task RequestReplies_ProgressIndependentlyWithoutSerializingSubmissions()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var server = context.CreateRouterSocket();
        var serverRid = RoutingId.From("independent-replies");
        var endpoint = $"inproc://independent-replies-{Guid.NewGuid():N}";
        server.SetRoutingId(serverRid);
        server.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        server.Bind(endpoint);
        using var client = new ZLinkRawRouterServicePort(
            context,
            RoutingId.From("independent-requests"),
            endpoint + "-source"
        );
        client.Start();
        client.Connect(endpoint, serverRid);

        const int recordCount = 16;
        var requests = new Task<ZLinkRawReplyEnvelope>[recordCount];
        var received = new Received?[recordCount];
        try
        {
            for (var sequence = 0; sequence < recordCount; sequence++)
                requests[sequence] = client.RequestAsync(
                    serverRid,
                    new ReadOnlyMemory<byte>[] { new byte[] { (byte)sequence } },
                    TimeSpan.FromSeconds(5)
                );

            for (var sequence = 0; sequence < recordCount; sequence++)
            {
                var record = Received.Create();
                received[sequence] = record;
                Assert.True(server.Recv(record));
                Assert.Equal(new byte[] { (byte)sequence }, record.SinglePartOrThrow().ToArray());
            }
            Assert.All(requests, request => Assert.False(request.IsCompleted));

            // Reply to the last request first: its submission must already
            // have reached the binding while every earlier reply was pending.
            for (var sequence = recordCount - 1; sequence >= 0; sequence--)
            {
                using var payload = Message.From(new byte[] { (byte)sequence });
                received[sequence]!.Reply().Message(payload).Submit();
                Assert.True(
                    SpinWait.SpinUntil(
                        () =>
                        {
                            client.TryReceive(out var unexpected);
                            unexpected?.Dispose();
                            return requests[sequence].IsCompleted;
                        },
                        TimeSpan.FromSeconds(5)
                    )
                );
                using var reply = await requests[sequence].WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(new byte[] { (byte)sequence }, Assert.Single(reply.Parts).ToArray());
                for (var pending = 0; pending < sequence; pending++)
                    Assert.False(requests[pending].IsCompleted);
            }
        }
        finally
        {
            foreach (var record in received)
                record?.Dispose();
        }
    }

    [Fact]
    public void RouteSendCall_ValidatesMessageBeforeSubmitCancellationCanRun()
    {
        Assert.Throws<InvalidOperationException>(() =>
            new ZLinkRouteSendCall<object>(
                runtime: null!,
                meshName: "mesh",
                targetNodeRid: RoutingId.From("target"),
                message: null!
            )
        );
    }

    [Fact]
    public void ManualPeerTombstone_ReassignmentKeepsOnlyLatestLogicalIdentity()
    {
        var connections = new ZLinkSpotPeerConnectionSet();
        var first = RoutingId.From("first");
        var second = RoutingId.From("second");

        connections.RetainManualPeerRid("tcp://127.0.0.1:7101", first);
        connections.RetainManualPeerRid("tcp://127.0.0.1:7101", second);

        Assert.False(connections.HasRetainedManualPeer(first));
        Assert.True(connections.HasRetainedManualPeer(second));
        Assert.False(new ZLinkSpotPeerConnectionSet().HasRetainedManualPeer(second));
    }

    [Fact]
    public void RouteSendFastFailure_DisposesEveryMessageBeforeHandoff()
    {
        var disposed = new List<Message>();
        for (var attempt = 0; attempt < 100; attempt++)
        {
            var parts = ZLinkMessageParts.Create(
                Message.From(new byte[] { 1, 2, 3 }),
                Message.From(new byte[] { 4, 5, 6 })
            );
            disposed.Add(parts[0]);
            disposed.Add(parts[1]);

            ZLinkRouteSendCall<object>.DisposeBeforeHandoff(parts);
        }

        Assert.Equal(200, disposed.Count);
        Assert.All(disposed, message => Assert.True(MessageTestAssertions.IsDisposed(message)));
    }

    [Fact]
    public async Task PublicRequest_AdmissionCompletesBeforeReplyAndCallsAreIsolated()
    {
        using var pair = new AdmissionPair();
        using var firstPayload = Message.From("first");
        using var secondPayload = Message.From("second");
        var first = StartPublicRequest(pair.Client.Request().Message(firstPayload));
        var second = StartPublicRequest(pair.Client.Request().Message(secondPayload));
        await first.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
        await second.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(first.Reply.IsCompleted);
        Assert.False(second.Reply.IsCompleted);
        using var receivedFirst = Received.Create();
        using var receivedSecond = Received.Create();
        Assert.True(pair.Server.Recv(receivedFirst));
        Assert.True(pair.Server.Recv(receivedSecond));
        using var firstReply = Message.From("first-reply");
        receivedFirst.Reply().Message(firstReply).Submit();
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    pair.DrainCompletions();
                    return first.Reply.IsCompleted;
                },
                TimeSpan.FromSeconds(2)
            )
        );
        ZLinkMessageParts.DisposeAll(await first);
        Assert.False(second.Reply.IsCompleted);
        using var secondReply = Message.From("second-reply");
        receivedSecond.Reply().Message(secondReply).Submit();
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    pair.DrainCompletions();
                    return second.Reply.IsCompleted;
                },
                TimeSpan.FromSeconds(2)
            )
        );
        ValueTask<IReadOnlyList<Message>> compatibleReply = second;
        ZLinkMessageParts.DisposeAll(await compatibleReply);
    }

    [Fact]
    public async Task NativeInfrastructureAdmission_DoesNotCompleteEnclosingUserStage()
    {
        using var pair = new AdmissionPair();
        using var payload = Message.From("authority lookup");
        var infrastructureDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var admitUser = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var userReply = new TaskCompletionSource<int>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var user = ZLinkRequestAdmission.Run<int>(async admission =>
        {
            var reply = await ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                pair.Client.Request().Message(payload),
                TimeSpan.FromSeconds(5)
            );
            ZLinkMessageParts.DisposeAll(reply);
            infrastructureDone.SetResult();
            await admitUser.Task;
            admission.Complete();
            return await userReply.Task;
        });
        using var received = Received.Create();
        Assert.True(pair.Server.Recv(received));
        Assert.False(user.Admitted.IsCompleted);
        using var response = Message.From("authority reply");
        received.Reply().Message(response).Submit();
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                {
                    pair.DrainCompletions();
                    return infrastructureDone.Task.IsCompleted;
                },
                TimeSpan.FromSeconds(2)
            )
        );
        Assert.False(user.Admitted.IsCompleted);
        Assert.False(user.Reply.IsCompleted);
        admitUser.SetResult();
        await user.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(user.Reply.IsCompleted);
        userReply.SetResult(42);
        Assert.Equal(42, await user);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublicRequest_BlockedAdmissionAndReplyFailWithSameCause(bool cancel)
    {
        using var pair = new AdmissionPair();
        var fillers = 0;
        for (var sequence = 0; sequence < 32; sequence++)
        {
            using var filler = Message.From(AdmissionPair.Payload(sequence));
            var submission = pair.Client.Send().Message(filler).Async();
            fillers++;
            if (submission.Result == SubmitResult.Backpressured)
                break;
        }
        using var cancellation = new CancellationTokenSource();
        using var payload = Message.From(AdmissionPair.Payload(100));
        var operation = new CountingRequestSubmitOperation(
            pair.Client.Request().Message(payload).Timeout(TimeSpan.FromSeconds(5))
        );
        var request = StartPublicRequest(
            operation,
            TimeSpan.FromMilliseconds(100),
            cancellation.Token
        );
        Assert.Equal(SubmitResult.Backpressured, operation.LastSubmission.Result);
        Assert.False(request.Admitted.IsCompleted);
        Assert.False(request.Reply.IsCompleted);
        if (cancel)
            cancellation.Cancel();
        var replyFailure = await Assert.ThrowsAnyAsync<Exception>(() =>
            request.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
        );
        var admissionFailure = await Assert.ThrowsAnyAsync<Exception>(() =>
            request.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Same(replyFailure, admissionFailure);
        if (cancel)
            Assert.IsAssignableFrom<OperationCanceledException>(replyFailure);
        else
            Assert.Equal(
                ZlinkRequestException.ErrorCode.TimedOut,
                Assert.IsType<ZlinkRequestException>(replyFailure).Result
            );
        Assert.Equal(1, operation.SubmissionCount);
        // Preserve the existing caller-cancellation connection and release the
        // pending native operation using the fixture's existing completion pump.
        for (var index = 0; index < fillers; index++)
        {
            using var filler = Received.Create();
            Assert.True(pair.Server.Recv(filler));
            pair.DrainCompletions();
        }
    }

    // Spec 04-messaging/08 section 3 E4: only Backpressured consumes the
    // binding's admitted task. The public default submission has Result=Ok and
    // no admitted task, so consuming it would fault inside the Framework.
    [Fact]
    public async Task OkSubmission_CompletesAdmissionWithoutConsumingBindingAdmitted()
    {
        var unobserved = new System.Collections.Concurrent.ConcurrentBag<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.Flatten().InnerExceptions)
            {
                if (
                    error is NullReferenceException
                    && error.StackTrace?.Contains(nameof(ZLinkRequestSubmissionOutcome)) == true
                )
                    unobserved.Add(error);
            }
        }

        var admitted = false;
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            admitted = await SubmitDefaultOkSubmissionAdmitsBeforeReply();
            for (var round = 0; round < 3; round++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
            await Task.Yield();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
        Assert.Empty(unobserved);
        Assert.True(admitted);
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static async Task<bool> SubmitDefaultOkSubmissionAdmitsBeforeReply()
    {
        var pending = new TaskCompletionSource<IReadOnlyList<Message>>();
        Task<IReadOnlyList<Message>>? reply = null;
        var request = ZLinkRequestAdmission.Run<IReadOnlyList<Message>>(admission =>
        {
            reply = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                new FixedSubmissionOperation(default),
                TimeSpan.FromSeconds(5),
                requestAdmission: admission
            );
            return new ValueTask<IReadOnlyList<Message>>(pending.Task);
        });
        Assert.Null(reply);
        var admitted = request.Admitted.IsCompletedSuccessfully;
        pending.SetResult([]);
        await request;
        return admitted;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FailedRequestAdmission_LeavesNoUnobservedObserver(bool indexed)
    {
        var unobserved = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var error in args.Exception.Flatten().InnerExceptions)
                if (error is ZlinkSubmitException)
                    unobserved.Enqueue(error);
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await ObserveClosedRequestAdmissionAsync(indexed);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Empty(unobserved);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining
    )]
    private static async Task ObserveClosedRequestAdmissionAsync(bool indexed)
    {
        RequestSubmission submission;
        ZlinkSubmitException expected;
        using (var pair = new AdmissionPair())
        {
            SendSubmission blocked = default;
            for (var sequence = 0; sequence < 32; sequence++)
            {
                using var filler = Message.From(AdmissionPair.Payload(sequence));
                blocked = pair.Client.Send().Message(filler).Async();
                if (blocked.Result == SubmitResult.Backpressured)
                    break;
            }
            Assert.Equal(SubmitResult.Backpressured, blocked.Result);
            using var payload = Message.From("closed-admission");
            submission = pair.Client.Request().Message(payload).Async();
            Assert.Equal(SubmitResult.Backpressured, submission.Result);
            Assert.False(submission.Admitted.IsCompleted);
            pair.Client.Dispose();
            expected = await Assert.ThrowsAsync<ZlinkSubmitException>(() => submission.Admitted);
            Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated, expected.Result);
            await Assert.ThrowsAsync<ZlinkSubmitException>(() => blocked.Admitted);
            Assert.Same(
                expected,
                await Assert.ThrowsAsync<ZlinkSubmitException>(() => submission.Reply)
            );
        }

        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var deadlines = new ZLinkRequestDeadlineIndex(lane);
        // Replay the public binding result after close. The admission task is already
        // terminal, so any discarded observer faults inline, before the GC assertion.
        // This removes continuation scheduling and test order from the reproduction.
        var request = ZLinkRequestAdmission.Run<IReadOnlyList<Message>>(admission =>
            new(
                ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                    new FixedSubmissionOperation(submission),
                    TimeSpan.FromSeconds(5),
                    requestAdmission: admission,
                    deadlines: indexed ? deadlines : null
                )
            )
        );
        Assert.Same(
            expected,
            await Assert.ThrowsAsync<ZlinkSubmitException>(() => request.AsTask())
        );
        Assert.Same(
            expected,
            await Assert.ThrowsAsync<ZlinkSubmitException>(() => request.Admitted.AsTask())
        );
        Assert.Equal(0, deadlines.PendingCount);
    }

    [Fact]
    public async Task TransportThousandHwmRequestsCreateNoDeadlineTimers()
    {
        using var pair = new AdmissionPair();
        using var setup = new CancellationTokenSource();
        SendSubmission blocked = default;
        for (var sequence = 0; sequence < 32; sequence++)
        {
            using var filler = Message.From(AdmissionPair.Payload(sequence));
            blocked = pair.Client.Send().Message(filler).Async(setup.Token);
            if (blocked.Result == SubmitResult.Backpressured)
                break;
        }
        Assert.Equal(SubmitResult.Backpressured, blocked.Result);
        var warmup = await Deadlines.RegisterAsync(TimeSpan.FromSeconds(5));
        warmup.Entry.Fail(new OperationCanceledException());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => warmup.Completion);
        var timers = Timer.ActiveCount;
        var requests =
            new List<Zlink.Framework.Contracts.Channels.ZLinkRequest<IReadOnlyList<Message>>>();
        for (var index = 0; index < 1000; index++)
        {
            using var payload = Message.From("blocked request");
            requests.Add(
                StartPublicRequest(
                    pair.Client.Request().Message(payload).Timeout(TimeSpan.FromSeconds(5))
                )
            );
        }
        // Registration yields while the owner visits its deadline index. Measure
        // all requests after that owner's queued registrations have completed.
        await _deadlineLane.RunAsync(static () => { });
        Console.WriteLine(
            $"hwm_requests=1000 timers_before={timers} timers_after={Timer.ActiveCount}"
        );
        // Timer.ActiveCount is process-wide: the test host and concurrent tests start and stop
        // their own timers, so the count moves by a few either way. A timer per request (or per
        // small group of requests) would add hundreds; any growth of 8 or more fails.
        Assert.InRange(Timer.ActiveCount - timers, int.MinValue, 7);
        Assert.Equal(1000, Deadlines.PendingCount);
        await Deadlines.DisposeAsync();
        foreach (var request in requests)
        {
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request.AsTask());
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request.Admitted.AsTask());
        }
        Assert.Equal(0, Deadlines.PendingCount);
        setup.Cancel();
    }

    [Fact]
    public async Task TransportResolveAndHwmConsumeOneAbsoluteEntryDeadline()
    {
        using var pair = new AdmissionPair();
        using var setup = new CancellationTokenSource();
        SendSubmission blocked = default;
        for (var i = 0; i < 32; i++)
        {
            using var filler = Message.From(AdmissionPair.Payload(i));
            blocked = pair.Client.Send().Message(filler).Async(setup.Token);
            if (blocked.Result == SubmitResult.Backpressured)
                break;
        }
        Assert.Equal(SubmitResult.Backpressured, blocked.Result);
        var time = new ControllableTimeProvider();
        await using var lane = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var index = new ZLinkRequestDeadlineIndex(lane, time);
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var submitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var route = new ZLinkPeerRouteObservation(1, 0, changed.Task);
        var started = time.GetTimestamp();
        var remainingAtSubmit = TimeSpan.Zero;
        var call = index.RunAsync(
            TimeSpan.FromSeconds(1),
            CancellationToken.None,
            (entry, terminal) =>
                ZLinkDurableRequest
                    .RequestAsync<IReadOnlyList<Message>>(
                        [],
                        started,
                        TimeSpan.FromSeconds(1),
                        (_, remaining, token) =>
                        {
                            remainingAtSubmit = remaining;
                            using var payload = Message.From("resolved-hwm-request");
                            var request = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                                pair.Client.Request().Message(payload).Timeout(remaining),
                                remaining,
                                token
                            );
                            submitted.SetResult();
                            return new(request);
                        },
                        CancellationToken.None,
                        () => route,
                        time,
                        terminal: terminal
                    )
                    .AsTask()
        );
        Assert.Equal(1, time.ActiveTimerCount);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(600));
        route = new(1, 1, new TaskCompletionSource().Task);
        changed.SetResult();
        await submitted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(TimeSpan.FromMilliseconds(400), remainingAtSubmit);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(400) - TimeSpan.FromTicks(1));
        Assert.False(call.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        var error = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            call.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
        Assert.Equal(0, index.PendingCount);
        Assert.Equal(1, time.ActiveTimerCount);
        setup.Cancel();
    }

    [Fact]
    public void NativeRequestPathHasNoCtsCreationSites()
    {
        var repository = Common.FrameworkTestEnvironment.GetRepoRoot();
        var sources = new[]
        {
            "framework/languages/dotnet/src/Zlink.Framework/Runtime/Messaging/ZLinkRequestSubmissionOutcome.cs",
            "framework/languages/dotnet/src/Zlink.Framework/Runtime/Messaging/ZLinkRequestDeadlineIndex.cs",
        };
        foreach (var source in sources)
        {
            var text = File.ReadAllText(Path.Combine(repository, source));
            Assert.DoesNotContain(nameof(CancellationTokenSource), text, StringComparison.Ordinal);
        }
    }

    private sealed class FixedSubmissionOperation(RequestSubmission submission)
        : RequestSubmitOperation
    {
        public RequestSubmitOperation Message(Message message) => this;

        public RequestSubmitOperation Timeout(TimeSpan timeout) => this;

        public IReadOnlyList<Message> Submit() => throw new NotSupportedException();

        public RequestSubmission Async(CancellationToken cancellationToken = default) => submission;
    }

    private Zlink.Framework.Contracts.Channels.ZLinkRequest<
        IReadOnlyList<Message>
    > StartPublicRequest(
        RequestSubmitOperation operation,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default
    ) =>
        ZLinkRequestAdmission.Run<IReadOnlyList<Message>>(admission => new ValueTask<
            IReadOnlyList<Message>
        >(
            ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                operation,
                timeout ?? TimeSpan.FromSeconds(5),
                cancellationToken,
                requestAdmission: admission,
                deadlines: Deadlines
            )
        ));

    private sealed class AdmissionPair : IDisposable
    {
        private readonly IContext _context = Systems.Zlink.Zlink.CreateContext();
        private readonly IPoller _completionPoller;
        private readonly PollEvent[] _completionEvents = new PollEvent[1];
        internal IRouterSocket Server { get; }
        internal IDealerSocket Client { get; }

        internal AdmissionPair()
        {
            _context.Options.AutoHwmEnabled = false;
            Server = _context.CreateRouterSocket();
            Client = _context.CreateDealerSocket();
            // The production HWM is unchanged; this fixture makes saturation
            // deterministic with a bounded number of full-size records.
            Server.Options.ReceiveHighWaterMark = 65_536UL + 64UL;
            Client.Options.SendHighWaterMark = 65_536UL + 64UL;
            Server.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
            Server.Options.Linger = TimeSpan.Zero;
            Client.Options.Linger = TimeSpan.Zero;
            var endpoint = $"inproc://submission-admission-{Guid.NewGuid():N}";
            Server.Bind(endpoint);
            Client.Connect(endpoint);
            using var ready = Message.From("ready");
            Client.Send().Message(ready).Submit();
            using var received = Received.Create();
            Assert.True(Server.Recv(received));
            Assert.Equal("ready", received.SinglePartOrThrow().GetString());
            _completionPoller = Systems.Zlink.Zlink.CreatePoller();
            _completionPoller.Add(Client, PollEventFlags.PollCompletion, 1);
        }

        internal void DrainCompletions() =>
            _completionPoller.Wait(_completionEvents, TimeSpan.Zero);

        internal async Task<bool> WaitForReceiveAsync()
        {
            _completionPoller.Add(Server, PollEventFlags.PollIn, 2);
            try
            {
                var events = new PollEvent[2];
                var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                // Keep the sole completion owner progressing while yielding to
                // the producer continuation before receiving the next record.
                // A completion event can wake the poller first; keep waiting for PollIn.
                while (DateTime.UtcNow < deadline)
                {
                    var remaining = deadline - DateTime.UtcNow;
                    var count = await Task.Run(() => _completionPoller.Wait(events, remaining));
                    if (
                        events
                            .Take(count)
                            .Any(e => e.Slot == 2 && (e.Revents & PollEventFlags.PollIn) != 0)
                    )
                        return true;
                }
                return false;
            }
            finally
            {
                _completionPoller.Remove(Server);
            }
        }

        internal static byte[] Payload(int sequence)
        {
            var payload = new byte[65_536];
            payload.AsSpan().Fill((byte)sequence);
            return payload;
        }

        public void Dispose()
        {
            _completionPoller.Dispose();
            Client.Dispose();
            Server.Dispose();
            _context.Dispose();
        }
    }

    private sealed class CountingRequestSubmitOperation : RequestSubmitOperation
    {
        private readonly RequestSubmitOperation _inner;

        internal CountingRequestSubmitOperation(RequestSubmitOperation inner) => _inner = inner;

        internal int SubmissionCount { get; private set; }

        internal RequestSubmission LastSubmission { get; private set; }

        internal long AllocatedBytes { get; private set; }

        internal CancellationToken SubmissionToken { get; private set; }

        public RequestSubmitOperation Message(Message message)
        {
            _inner.Message(message);
            return this;
        }

        public RequestSubmitOperation Timeout(TimeSpan timeout)
        {
            _inner.Timeout(timeout);
            return this;
        }

        public IReadOnlyList<Message> Submit() => _inner.Submit();

        public RequestSubmission Async(CancellationToken cancellationToken = default)
        {
            SubmissionCount++;
            SubmissionToken = cancellationToken;
            var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            LastSubmission = _inner.Async(cancellationToken);
            AllocatedBytes = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            return LastSubmission;
        }
    }
}
