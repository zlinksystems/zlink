using System.Diagnostics;
using System.Text;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class ExpiredBackpressuredRequestWithdrawalTests
{
    private const int FillerRecordBytes = 65536;
    private const ulong PipeHighWaterMark = 1;

    [Fact]
    public async Task Site1_ClientServer_BackpressuredRequestDeadlineBeforeAdmission_CancelsSubmissionToken()
    {
        var time = new ControlledTimeProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        time.Advance(TimeSpan.FromMilliseconds(50));

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.True(token.IsCancellationRequested);
    }

    [Fact]
    public async Task Site1_ClientServer_BackpressuredRequestShutdownBeforeAdmission_CancelsSubmissionToken()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var runtimeStop = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            runtimeStop.Token,
            errors,
            new ZLinkRuntimeTaskRunner(errors, runtimeStop.Token)
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        runtimeStop.Cancel();

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        Assert.True(token.IsCancellationRequested);
    }

    [Fact]
    public async Task Site1_ClientServer_BackpressuredRequestDeadlineAfterAdmission_DoesNotCancelBindingToken()
    {
        var time = new ControlledTimeProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            timeProvider: time
        );
        var submission = ZLinkClientServerClientRuntime.SubmissionCancellation.ForSubmission(
            CancellationToken.None
        );
        var token = submission.Token;
        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var waiting = client
            .AwaitBackpressuredReplyAsync(
                admitted.Task,
                reply.Task,
                TimeSpan.FromMilliseconds(50),
                CancellationToken.None,
                null,
                CancellationToken.None,
                submission
            )
            .AsTask();
        admitted.SetResult();
        await Task.Delay(20);
        time.Advance(TimeSpan.FromMilliseconds(50));

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            waiting.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.False(token.IsCancellationRequested);
    }

    [Fact]
    public async Task Site2a_MeshNode_DurableRequestExpiredWhileBackpressured_IsNotSentWhenWritable()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var time = new ControlledTimeProvider();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site2a-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site2a",
            deadlineTimeProvider: time,
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site2a-{Guid.NewGuid():N}";
        using var completions = await ConnectAndSaturateRouterPipeAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        const string marker = "ZL418-EXPIRED-SITE2A-MARKER";
        var requestTask = node.RequestToNodeDirectAsync(
                rid,
                [Message.From(marker)],
                SendFlags.None,
                null,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                static reply => reply,
                static failure => failure
            )
            .AsTask();

        await WaitUntilAsync(() => node.PendingOperationCount == 1);
        Assert.False(
            requestTask.IsCompleted,
            "Expected RequestToNodeDirectAsync to wait on Backpressured admission."
        );
        time.Advance(TimeSpan.FromSeconds(5));
        await node.ExpireOperationsAsync();
        var error = await Assert.ThrowsAnyAsync<Exception>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.True(
            error is ZlinkRequestException { Result: ZlinkRequestException.ErrorCode.TimedOut }
                or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded },
            $"Unexpected failure: {error}"
        );

        var received = await ResumeAndVerifyPresentBeforeSentinelAsync(source, target, rid, marker);
        Assert.False(
            received,
            "Expired backpressured RouteMesh durable request was transmitted after pipe became writable."
        );
    }

    [Fact]
    public async Task Site2b_SubmitIndexedAsync_ExpiredWhileBackpressured_IsNotSentWhenWritable()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var rid = RoutingId.From("zl418-site2b-target");
        var endpoint = $"inproc://zl418-site2b-{Guid.NewGuid():N}";
        using var completions = await ConnectAndPauseRouterPipeAsync(source, target, rid, endpoint);

        var time = new ControlledTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var deadlines = new ZLinkRequestDeadlineIndex(lane, time);

        const string marker = "ZL418-EXPIRED-SITE2B-MARKER";
        using var payload = Message.From(marker);
        SubmitResult? observedResult = null;
        var op = new RecordingRequestSubmitOperation(
            source.Request(rid).Message(payload).Timeout(TimeSpan.FromSeconds(5)),
            _ => { },
            submission => observedResult = submission.Result
        );
        var requestTask = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
            op,
            TimeSpan.FromMilliseconds(50),
            CancellationToken.None,
            deadlines: deadlines
        );
        await WaitUntilAsync(() => observedResult == SubmitResult.Backpressured);
        time.Advance(TimeSpan.FromMilliseconds(50));

        var error = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);

        var received = await ResumeAndVerifyPresentBeforeSentinelAsync(source, target, rid, marker);
        Assert.False(
            received,
            "Expired backpressured SubmitIndexedAsync request was transmitted after pipe became writable."
        );
    }

    [Fact]
    public async Task Site3_SubmitActorPacketAsync_BoundLifetimeCanceledWhileBackpressured_UnblocksAndIsNotSent()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site3-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site3",
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site3-{Guid.NewGuid():N}";
        using var completions = await ConnectAndSaturateRouterPipeAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        const string marker = "ZL418-CANCELED-SITE3-MARKER";
        var wire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 418,
            operation: new MeshOperationId(1, 418),
            actor: new ActorRef("a1", 1, "zl418-site3", rid),
            targetGeneration: 1,
            authorityGeneration: 1,
            leaseGeneration: 1,
            payloadBytes: Encoding.UTF8.GetByteCount(marker),
            boundSession: ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                RoutingId.From("sess-1"),
                1,
                1
            )
        );
        using var boundLifetime = new CancellationTokenSource();
        var submitTask = node.SubmitActorPacketAsync(
                rid,
                1,
                wire,
                [Message.From(marker)],
                418,
                TimeSpan.FromSeconds(5),
                static (_, _) => ValueTask.CompletedTask,
                CancellationToken.None,
                boundLifetime: boundLifetime.Token
            )
            .AsTask();

        Assert.False(
            submitTask.IsCompleted,
            "Expected SubmitActorPacketAsync to wait on Backpressured admission."
        );

        boundLifetime.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            submitTask.WaitAsync(TimeSpan.FromSeconds(2))
        );

        var received = await ResumeAndVerifyPresentBeforeSentinelAsync(source, target, rid, marker);
        Assert.False(
            received,
            "Canceled backpressured bound-session Actor request was transmitted after pipe became writable."
        );
    }

    [Fact]
    public async Task Site2a_MeshNode_DurableRequestExpiredAfterAdmission_KeepsLateReplyCleanupUnchanged()
    {
        var time = new ControlledTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site2a-post-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site2a-post",
            deadlineTimeProvider: time,
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site2a-post-{Guid.NewGuid():N}";
        using var completions = await ConnectRouterPipeReadyAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        const string marker = "ZL418-ADMITTED-SITE2A-MARKER";
        var requestTask = node.RequestToNodeDirectAsync(
                rid,
                [Message.From(marker)],
                SendFlags.None,
                null,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                static reply => reply,
                static failure => failure
            )
            .AsTask();

        // Confirm outbound admission completed and target received the request.
        using var received = await ReceiveOneAsync(target);
        Assert.NotNull(received.RoutingId);

        // Expire after admission (phase == Reply).
        time.Advance(TimeSpan.FromSeconds(5));
        await node.ExpireOperationsAsync();
        var error = await Assert.ThrowsAnyAsync<Exception>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.True(
            error is ZlinkRequestException { Result: ZlinkRequestException.ErrorCode.TimedOut }
                or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded },
            $"Unexpected failure: {error}"
        );

        // Send a late reply; binding Reply must still receive and let Framework dispose it cleanly.
        using var lateReply = Message.From("late-reply-site2a");
        received.Reply().Message(lateReply).Submit();
        await Task.Delay(50);
    }

    [Fact]
    public async Task Site2b_SubmitIndexedAsync_ExpiredAfterAdmission_DoesNotCancelTokenAndCleansUpLateReply()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var rid = RoutingId.From("zl418-site2b-post-target");
        var endpoint = $"inproc://zl418-site2b-post-{Guid.NewGuid():N}";
        source.SetRoutingId(RoutingId.From($"src-{Guid.NewGuid():N}"));
        target.SetRoutingId(rid);
        target.Bind(endpoint);
        source.Options.SetConnectRoutingId(rid);
        source.Connect(endpoint);
        using var completions = new TestCompletionPollerDriver(source);
        await WaitForRouteAsync(source);
        using (var handshake = Message.From("ready"))
            source.Send(rid).Message(handshake).Submit();
        using (var hs = await ReceiveOneAsync(target)) { }

        var time = new ControlledTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var deadlines = new ZLinkRequestDeadlineIndex(lane, time);

        var recordedToken = CancellationToken.None;
        using var payload = Message.From("ZL418-ADMITTED-SITE2B-MARKER");
        var op = new RecordingRequestSubmitOperation(
            source.Request(rid).Message(payload).Timeout(TimeSpan.FromSeconds(5)),
            ct => recordedToken = ct
        );

        var requestTask = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
            op,
            TimeSpan.FromMilliseconds(50),
            CancellationToken.None,
            deadlines: deadlines
        );
        using var received = await ReceiveOneAsync(target);
        Assert.True(recordedToken.CanBeCanceled);

        // Expire deadline after admission (phase == Reply).
        time.Advance(TimeSpan.FromMilliseconds(50));
        var error = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, error.Result);
        Assert.False(
            recordedToken.IsCancellationRequested,
            "Post-admission expiration must not cancel binding Reply."
        );

        // Late reply arrives; binding Reply still receives it and Framework disposes it cleanly.
        using var lateReply = Message.From("late-reply-site2b");
        received.Reply().Message(lateReply).Submit();
        await Task.Delay(50);
    }

    [Fact]
    public async Task Site3_SubmitActorPacketAsync_BoundLifetimeCanceledAfterAdmission_DoesNotCancelLateReplyCleanup()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site3-post-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site3-post",
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site3-post-{Guid.NewGuid():N}";
        using var completions = await ConnectRouterPipeReadyAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        const string marker = "ZL418-ADMITTED-SITE3-MARKER";
        var wire = ZLinkServiceWireCodec.CreateActorRecord(
            request: true,
            correlation: 419,
            operation: new MeshOperationId(1, 419),
            actor: new ActorRef("a1", 1, "zl418-site3-post", rid),
            targetGeneration: 1,
            authorityGeneration: 1,
            leaseGeneration: 1,
            payloadBytes: Encoding.UTF8.GetByteCount(marker),
            boundSession: ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                RoutingId.From("sess-post"),
                1,
                1
            )
        );
        var delivered = 0;
        using var boundLifetime = new CancellationTokenSource();
        await node.SubmitActorPacketAsync(
            rid,
            1,
            wire,
            [Message.From(marker)],
            419,
            TimeSpan.FromSeconds(5),
            (_, _) =>
            {
                Interlocked.Increment(ref delivered);
                return ValueTask.CompletedTask;
            },
            CancellationToken.None,
            boundLifetime: boundLifetime.Token
        );

        using var received = await ReceiveOneAsync(target);
        Assert.NotNull(received.RoutingId);

        // Cancel boundLifetime AFTER admission completed.
        boundLifetime.Cancel();

        // Late reply arrives; ObserveActorReplyAsync must drain and dispose without delivering.
        using var lateReply = Message.From("late-reply-site3");
        received.Reply().Message(lateReply).Submit();
        await Task.Delay(50);
        Assert.Equal(0, Volatile.Read(ref delivered));
    }

    [Fact]
    public async Task Site4_PrepareCanonicalRelocationAsync_ExpiredWhileBackpressured_WithdrawsPrepareAndSendsNoChunks()
    {
        var time = new ControlledTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site4-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site4",
            deadlineTimeProvider: time,
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site4-{Guid.NewGuid():N}";
        using var completions = await ConnectAndSaturateRouterPipeAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        var payload = ZLinkRelocationTransferPayload.Create(
            new ZLinkRelocationEnvelope(
                Guid.NewGuid(),
                1,
                new byte[32],
                [
                    new ZLinkRelocationParticipantEnvelope(
                        new ZLinkAuthorityKey("actor:mesh:actor"),
                        ZLinkPlacementObjectKind.Actor,
                        1,
                        1,
                        Encoding.UTF8.GetBytes("ZL418-RELOC-CHUNK"),
                        [],
                        []
                    ),
                ]
            ),
            1024
        );
        var sourceRid = RoutingId.From("zl418-site4-source");
        node.SetRoutingId(sourceRid);
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 4180),
            1,
            new("source-owner", 1, sourceRid, 1, "v-source"),
            new(rid, 1, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, string.Empty, "actor", 1, 1),
            sourceRid,
            1,
            (ulong)payload.TotalLength,
            (uint)payload.ChunkCount,
            payload.ChecksumCrc32c,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );

        var requestTask = node.PrepareCanonicalRelocationAsync(
                rid,
                prepare,
                payload,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
            .AsTask();

        await WaitUntilAsync(() => node.PendingOperationCount == 1);
        Assert.False(
            requestTask.IsCompleted,
            "Expected PrepareCanonicalRelocationAsync to wait on Backpressured admission."
        );

        time.Advance(TimeSpan.FromSeconds(5));
        await node.ExpireOperationsAsync();
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);

        var receivedAnyBeforeSentinel = await ResumeAndVerifyAnyUnexpectedBeforeSentinelAsync(
            source,
            target,
            rid
        );
        Assert.False(
            receivedAnyBeforeSentinel,
            "Expired backpressured relocation prepare or state chunks were transmitted after pipe became writable."
        );
    }

    [Fact]
    public async Task Site4_PrepareCanonicalRelocationAsync_ExpiredAfterAdmission_KeepsLateReplyCleanupUnchanged()
    {
        var time = new ControlledTimeProvider();
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = context.CreateRouterSocket();
        await using var target = context.CreateRouterSocket();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        var rid = RoutingId.From("zl418-site4-post-target");
        await using var node = new ZLinkManagedMeshNode(
            context,
            "zl418-site4-post",
            deadlineTimeProvider: time,
            directRequestSocket: source,
            peersByRid: peers
        );
        var endpoint = $"inproc://zl418-site4-post-{Guid.NewGuid():N}";
        using var completions = await ConnectRouterPipeReadyAsync(
            source,
            target,
            rid,
            endpoint,
            node,
            peers
        );

        var payload = ZLinkRelocationTransferPayload.Create(
            new ZLinkRelocationEnvelope(
                Guid.NewGuid(),
                1,
                new byte[32],
                [
                    new ZLinkRelocationParticipantEnvelope(
                        new ZLinkAuthorityKey("actor:mesh:actor"),
                        ZLinkPlacementObjectKind.Actor,
                        1,
                        1,
                        Encoding.UTF8.GetBytes("ZL418-RELOC-CHUNK"),
                        [],
                        []
                    ),
                ]
            ),
            1024
        );
        var sourceRid = RoutingId.From("zl418-site4-post-source");
        node.SetRoutingId(sourceRid);
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 4181),
            1,
            new("source-owner", 1, sourceRid, 1, "v-source"),
            new(rid, 1, "target-owner", 1),
            ZLinkRelocationRole.Source,
            new(1, string.Empty, "actor", 1, 1),
            sourceRid,
            1,
            (ulong)payload.TotalLength,
            (uint)payload.ChunkCount,
            payload.ChecksumCrc32c,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );

        var requestTask = node.PrepareCanonicalRelocationAsync(
                rid,
                prepare,
                payload,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
            .AsTask();

        // Prepare request and its state chunk are admitted and received on target.
        using var prepareReceived = await ReceiveOneAsync(target);
        using var chunkReceived = await ReceiveOneAsync(target);

        time.Advance(TimeSpan.FromSeconds(5));
        await node.ExpireOperationsAsync();
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            requestTask.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);

        // Late reply arrives after expiry; ObserveNativeDeadlineReplyAsync disposes it cleanly.
        using var lateReply = Message.From("late-relocation-reply");
        prepareReceived.Reply().Message(lateReply).Submit();
        await Task.Delay(50);
    }

    [Fact]
    public async Task RecycledPreAdmissionCancellation_PriorOperationCompletion_DoesNotCancelSubsequentBackpressuredRequest()
    {
        // 1. PendingOperation: immediate SubmitResult.Ok returns preAdmission to pool without attaching.
        var opA = new ZLinkManagedMeshNode.PendingOperation(
            new MeshOperationId(1, 9001),
            MeshOperationKind.NodeRequest,
            default
        );
        var first = ZLinkPreAdmissionCancellation.Rent(CancellationToken.None);
        first.Complete();

        var second = ZLinkPreAdmissionCancellation.Rent(CancellationToken.None);
        Assert.Same(first, second);
        var pendingAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        second.ObserveAdmission(pendingAdmission.Task);
        try
        {
            opA.Complete();
            Assert.False(
                second.Token.IsCancellationRequested,
                "Completing an immediately-admitted PendingOperation must never cancel a recycled ZLinkPreAdmissionCancellation."
            );
        }
        finally
        {
            second.Dispose();
        }

        // 2. ZLinkRequestDeadlineIndex.Entry: immediate SubmitResult.Ok returns preAdmission to pool
        // without attaching to _backpressuredCancellation, so failing Entry A cannot cancel Request B.
        var time = new ControlledTimeProvider();
        await using var lane = new ZLinkStateLane();
        await using var deadlines = new ZLinkRequestDeadlineIndex(lane, time);
        var entryA = new ZLinkRequestDeadlineIndex.Entry(deadlines, TimeSpan.FromSeconds(5));
        entryA.PublishTerminalAuthority();

        var third = ZLinkPreAdmissionCancellation.Rent(CancellationToken.None);
        entryA.AttachPreAdmission(third, backpressured: false);
        entryA.ReleasePreAdmission();

        var fourth = ZLinkPreAdmissionCancellation.Rent(CancellationToken.None);
        Assert.Same(third, fourth);
        fourth.ObserveAdmission(pendingAdmission.Task);
        try
        {
            entryA.Fail(new ZlinkRequestException(ZlinkRequestException.ErrorCode.TimedOut));
            Assert.False(
                fourth.Token.IsCancellationRequested,
                "Failing an immediately-admitted deadline Entry must never cancel a recycled ZLinkPreAdmissionCancellation."
            );
        }
        finally
        {
            fourth.Dispose();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        var deadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        while (!predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("Timed out waiting for expected runtime state.");
            await Task.Delay(1);
        }
    }

    private static async Task<TestCompletionPollerDriver> ConnectRouterPipeReadyAsync(
        IRouterSocket source,
        IRouterSocket target,
        RoutingId rid,
        string endpoint,
        ZLinkManagedMeshNode node,
        Dictionary<RoutingId, ZLinkMeshPeer> peers
    )
    {
        source.SetRoutingId(RoutingId.From($"src-{Guid.NewGuid():N}"));
        target.SetRoutingId(rid);
        target.Bind(endpoint);
        source.Options.SetConnectRoutingId(rid);
        source.Connect(endpoint);
        var completions = new TestCompletionPollerDriver(source);
        await WaitForRouteAsync(source);
        using (var handshake = Message.From("ready"))
            source.Send(rid).Message(handshake).Submit();
        using (var hs = await ReceiveOneAsync(target)) { }
        var route = Assert.Single(source.RoutesSnapshot());
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = rid,
            PhysicalRoutingId = rid,
            LifecycleGeneration = 1,
            RouteGeneration = route.RouteGeneration,
            Admitted = true,
            State = MeshPeerState.Admitted,
            Liveness = new ZLinkServiceLiveness(0),
        };
        peers.Add(rid, peer);
        node._selectedRoutes.Apply([route]);
        node._channelSelection.PrepareRouterTargets(peers);
        return completions;
    }

    private static async Task<Received> ReceiveOneAsync(IRouterSocket target)
    {
        var deadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            var received = Received.Create();
            if (target.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();
            await Task.Delay(1);
        }
        throw new TimeoutException("Timed out waiting for message on target router socket.");
    }

    private sealed class RecordingRequestSubmitOperation(
        RequestSubmitOperation inner,
        Action<CancellationToken> onAsync,
        Action<RequestSubmission>? onSubmission = null
    ) : RequestSubmitOperation
    {
        public RequestSubmitOperation Message(Message message) => inner.Message(message);

        public RequestSubmitOperation Timeout(TimeSpan timeout) => inner.Timeout(timeout);

        public IReadOnlyList<Message> Submit() => inner.Submit();

        public RequestSubmission Async(CancellationToken cancellationToken = default)
        {
            onAsync(cancellationToken);
            var submission = inner.Async(cancellationToken);
            onSubmission?.Invoke(submission);
            return submission;
        }
    }

    private static async Task<TestCompletionPollerDriver> ConnectAndPauseRouterPipeAsync(
        IRouterSocket source,
        IRouterSocket target,
        RoutingId rid,
        string endpoint
    )
    {
        source.SetRoutingId(RoutingId.From($"src-{Guid.NewGuid():N}"));
        target.SetRoutingId(rid);
        target.Bind(endpoint);
        source.Options.SetConnectRoutingId(rid);
        source.Connect(endpoint);
        var completions = new TestCompletionPollerDriver(source);
        await WaitForRouteAsync(source);
        using (var handshake = Message.From("ready"))
            source.Send(rid).Message(handshake).Submit();
        using (var hs = Received.Create())
        {
            var hsDeadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
            while (!target.Recv(hs, RecvFlags.DontWait) && Stopwatch.GetTimestamp() < hsDeadline)
                await Task.Delay(1);
        }
        using var monitor = source.MonitorOpen(SocketEvent.SendFlowPaused);
        target.SetReceiveFlowState(ReceiveFlowState.Paused);
        var pauseDeadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        MonitorEvent? ev = null;
        while (ev is null && Stopwatch.GetTimestamp() < pauseDeadline)
        {
            ev = monitor.Recv(RecvFlags.DontWait);
            if (ev is null)
                await Task.Delay(1);
        }
        Assert.Equal(MonitorEventType.SendFlowPaused, ev?.Event);
        return completions;
    }

    private static async Task<TestCompletionPollerDriver> ConnectAndSaturateRouterPipeAsync(
        IRouterSocket source,
        IRouterSocket target,
        RoutingId rid,
        string endpoint,
        ZLinkManagedMeshNode node,
        Dictionary<RoutingId, ZLinkMeshPeer> peers
    )
    {
        var completions = await ConnectAndPauseRouterPipeAsync(source, target, rid, endpoint);
        var route = Assert.Single(source.RoutesSnapshot());
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = rid,
            PhysicalRoutingId = rid,
            LifecycleGeneration = 1,
            RouteGeneration = route.RouteGeneration,
            Admitted = true,
            State = MeshPeerState.Admitted,
            Liveness = new ZLinkServiceLiveness(0),
        };
        peers.Add(rid, peer);
        node._selectedRoutes.Apply([route]);
        node._channelSelection.PrepareRouterTargets(peers);
        return completions;
    }

    private static async Task WaitForRouteAsync(IRouterSocket source)
    {
        var readyBy = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        while (source.RoutesSnapshot().Count == 0 && Stopwatch.GetTimestamp() < readyBy)
            await Task.Delay(1);
        Assert.Single(source.RoutesSnapshot());
    }

    private static async Task<bool> ResumeAndVerifyPresentBeforeSentinelAsync(
        IRouterSocket source,
        IRouterSocket target,
        RoutingId rid,
        string marker
    )
    {
        var markerBytes = Encoding.UTF8.GetBytes(marker);
        var sentinel = $"ZL418-SENTINEL-{Guid.NewGuid():N}";
        var sentinelBytes = Encoding.UTF8.GetBytes(sentinel);
        target.SetReceiveFlowState(ReceiveFlowState.Running);
        using (var sentinelMessage = Message.From(sentinel))
            await source
                .Send(rid)
                .Message(sentinelMessage)
                .Async()
                .EnsureAcceptedAsync()
                .WaitAsync(TimeSpan.FromSeconds(2));

        var foundMarker = false;
        var deadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            using var received = Received.Create();
            if (target.Recv(received, RecvFlags.DontWait))
            {
                var isSentinel = false;
                foreach (var part in received.Parts)
                {
                    if (part.AsReadOnlySpan().IndexOf(markerBytes) >= 0)
                        foundMarker = true;
                    if (part.AsReadOnlySpan().IndexOf(sentinelBytes) >= 0)
                        isSentinel = true;
                }
                if (isSentinel)
                    return foundMarker;
            }
            else
            {
                await Task.Delay(1);
            }
        }
        throw new TimeoutException("Timed out waiting for FIFO sentinel on target router socket.");
    }

    private static async Task<bool> ResumeAndVerifyAnyUnexpectedBeforeSentinelAsync(
        IRouterSocket source,
        IRouterSocket target,
        RoutingId rid
    )
    {
        var sentinel = $"ZL418-SENTINEL-{Guid.NewGuid():N}";
        var sentinelBytes = Encoding.UTF8.GetBytes(sentinel);
        target.SetReceiveFlowState(ReceiveFlowState.Running);
        using (var sentinelMessage = Message.From(sentinel))
            await source
                .Send(rid)
                .Message(sentinelMessage)
                .Async()
                .EnsureAcceptedAsync()
                .WaitAsync(TimeSpan.FromSeconds(2));

        var foundUnexpected = false;
        var deadline = Stopwatch.GetTimestamp() + 2 * Stopwatch.Frequency;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            using var received = Received.Create();
            if (target.Recv(received, RecvFlags.DontWait))
            {
                var isSentinel = false;
                foreach (var part in received.Parts)
                {
                    if (part.AsReadOnlySpan().IndexOf(sentinelBytes) >= 0)
                        isSentinel = true;
                }
                if (isSentinel)
                    return foundUnexpected;
                foundUnexpected = true;
            }
            else
            {
                await Task.Delay(1);
            }
        }
        throw new TimeoutException("Timed out waiting for FIFO sentinel on target router socket.");
    }

    private sealed class ControlledTimeProvider : TimeProvider
    {
        private long _ticks = TimeSpan.TicksPerSecond;
        private readonly List<ControlledTimer> _timers = [];
        private readonly object _gate = new();

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Volatile.Read(ref _ticks);

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = new ControlledTimer(this, callback, state);
            lock (_gate)
                _timers.Add(timer);
            timer.Change(dueTime, period);
            return timer;
        }

        public void Advance(TimeSpan delta)
        {
            var now = Interlocked.Add(ref _ticks, delta.Ticks);
            List<ControlledTimer>? due = null;
            lock (_gate)
            {
                foreach (var timer in _timers)
                {
                    if (timer.TakeIfDue(now))
                    {
                        due ??= [];
                        due.Add(timer);
                    }
                }
            }
            if (due is null)
                return;
            foreach (var timer in due)
                timer.Fire();
        }

        private sealed class ControlledTimer(
            ControlledTimeProvider owner,
            TimerCallback callback,
            object? state
        ) : ITimer
        {
            private long _dueAt = long.MaxValue;
            private bool _disposed;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._gate)
                {
                    if (_disposed)
                        return false;
                    _dueAt =
                        dueTime == Timeout.InfiniteTimeSpan
                            ? long.MaxValue
                            : owner.GetTimestamp() + Math.Max(0L, dueTime.Ticks);
                    return true;
                }
            }

            public bool TakeIfDue(long now)
            {
                if (_disposed || _dueAt > now)
                    return false;
                _dueAt = long.MaxValue;
                return true;
            }

            public void Fire() => callback(state);

            public void Dispose()
            {
                lock (owner._gate)
                {
                    _disposed = true;
                    _dueAt = long.MaxValue;
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
