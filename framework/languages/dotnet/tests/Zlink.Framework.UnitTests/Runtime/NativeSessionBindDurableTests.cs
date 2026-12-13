using System.Collections.Concurrent;
using System.Diagnostics;
using Google.Protobuf;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed partial class StatefulServiceRuntimeTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ApplicationRequest_OtherGenerationAdmittedPeerPreservesTerminalWithoutSubmission(
        bool actorRequest,
        bool authorityChanged
    )
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(
                    ApplicationRequest_OtherGenerationAdmittedPeerPreservesTerminalWithoutSubmission
                )
            )
        )
            return;
        var time = new ControllableTimeProvider();
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("application-authority-source"));
        var target = RoutingId.From("application-authority-target");
        var endpoint = $"inproc://application-authority-{Guid.NewGuid():N}";
        const ulong olderGeneration = 7;
        const ulong targetGeneration = 11;
        var actor = new ActorRef("authority-actor", 1, "mesh", target);
        source.ObserveActorAuthority(actor, targetGeneration, 1, 1);
        source.ObserveSpotAuthority(target, "authority-spot", 1, targetGeneration, 1, 1);
        source.SetPeerExpectation(
            target,
            endpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            targetGeneration
        );
        var completed = new TaskCompletionSource<MeshReceiveRecord>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetCompletionHandlerCore(
            (record, parts) =>
            {
                Assert.Empty(parts);
                completed.TrySetResult(record);
                return true;
            }
        );
        source.Start();
        await source._lane.RunAsync(() =>
            source._peersByRid.Add(
                target,
                new ZLinkMeshPeer(1)
                {
                    RoutingId = target,
                    LifecycleGeneration = olderGeneration,
                    Admitted = true,
                    State = MeshPeerState.Admitted,
                }
            )
        );
        using var payload = Message.From(new byte[] { 1 });
        var timeout = TimeSpan.FromSeconds(2);
        MeshOperationId operation;
        var submitted = actorRequest
            ? source.RequestToActor(actor, [payload], out operation, timeout)
            : source.RequestToSpot(
                "source-spot",
                target,
                "authority-spot",
                1,
                [payload],
                out operation,
                timeout,
                SendFlags.None,
                default
            );
        Assert.Equal(SubmitResult.Ok, submitted);
        Assert.False(completed.Task.IsCompleted);
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        Assert.Equal(1, source.PendingOperationCount);
        if (authorityChanged)
            source.RemovePeerExpectation(target, endpoint);
        else
            time.AdvanceMonotonic(timeout);
        var completion = await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(operation, completion.OperationId);
        Assert.Equal(
            (int)(authorityChanged ? RequestResult.NotConnected : RequestResult.TimedOut),
            completion.TerminalResult
        );
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        Assert.Equal(0, source.PendingOperationCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InstanceSpotRequest_OtherGenerationAdmittedPeerWaitsForTargetGeneration(
        bool authorityChanged
    )
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(InstanceSpotRequest_OtherGenerationAdmittedPeerWaitsForTargetGeneration)
            )
        )
            return;
        var time = new ControllableTimeProvider();
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("instance-authority-source"));
        var target = RoutingId.From("instance-authority-target");
        var endpoint = $"inproc://instance-authority-{Guid.NewGuid():N}";
        const ulong olderGeneration = 7;
        const ulong targetGeneration = 11;
        source.SetPeerExpectation(
            target,
            endpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            targetGeneration
        );
        var completed = new TaskCompletionSource<MeshReceiveRecord>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetCompletionHandlerCore(
            (record, parts) =>
            {
                Assert.Empty(parts);
                completed.TrySetResult(record);
                return true;
            }
        );
        source.Start();
        await source._lane.RunAsync(() =>
            source._peersByRid.Add(
                target,
                new ZLinkMeshPeer(1)
                {
                    RoutingId = target,
                    LifecycleGeneration = olderGeneration,
                    Admitted = true,
                    State = MeshPeerState.Admitted,
                }
            )
        );
        var activation = new InstanceSpotActivationTarget(
            "mesh",
            target,
            targetGeneration,
            "instance-spot",
            "sample",
            "descriptor"
        );
        using var first = Message.From(new byte[] { 1 });
        var timeout = TimeSpan.FromSeconds(2);
        Assert.Equal(
            SubmitResult.Ok,
            source.ActivateInstanceSpot(
                activation,
                "caller",
                [first],
                true,
                out var operation,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds()),
                timeout
            )
        );
        Assert.False(completed.Task.IsCompleted);
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        Assert.Equal(1, source.PendingOperationCount);
        using var sendPart = Message.From(new byte[] { 2 });
        Assert.Equal(
            SubmitResult.NotConnected,
            source.ActivateInstanceSpot(
                activation,
                "caller",
                [sendPart],
                false,
                out _,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds())
            )
        );
        if (authorityChanged)
            source.RemovePeerExpectation(target, endpoint);
        else
            time.AdvanceMonotonic(timeout);
        var completion = await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(operation, completion.OperationId);
        Assert.Equal(
            (int)(authorityChanged ? RequestResult.NotConnected : RequestResult.TimedOut),
            completion.TerminalResult
        );
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        Assert.Equal(0, source.PendingOperationCount);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ActorSend_AuthorityPrecedesRoute(bool hasAuthority, bool olderPeer)
    {
        await using var native = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(native, "actor-send-authority-source");
        var target = RoutingId.From("actor-send-authority-target");
        var actor = new ActorRef("authority-actor", 1, "mesh", target);
        if (hasAuthority)
            source.ObserveActorAuthority(actor, 11, 1, 1);
        source.Start();
        if (olderPeer)
            await source._lane.RunAsync(() =>
                source._peersByRid.Add(
                    target,
                    new ZLinkMeshPeer(1)
                    {
                        RoutingId = target,
                        LifecycleGeneration = 7,
                        Admitted = true,
                        State = MeshPeerState.Admitted,
                    }
                )
            );
        using var payload = Message.From(new byte[] { 1 });
        Assert.Equal(
            hasAuthority ? SubmitResult.NotConnected : SubmitResult.NotFound,
            source.SendToActor(actor, [payload])
        );
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task DirectSend_AuthorityPrecedesRoute(
        bool actorSend,
        bool hasAuthority,
        bool olderPeer
    )
    {
        await using var native = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(native, "actor-send-authority-source");
        var target = RoutingId.From("actor-send-authority-target");
        var actor = new ActorRef("authority-actor", 1, "mesh", target);
        if (hasAuthority)
        {
            source.ObserveActorAuthority(actor, 11, 1, 1);
            source.ObserveSpotAuthority(target, "authority-spot", 1, 11, 1, 1);
        }
        source.Start();
        if (olderPeer)
            await source._lane.RunAsync(() =>
                source._peersByRid.Add(
                    target,
                    new ZLinkMeshPeer(1)
                    {
                        RoutingId = target,
                        LifecycleGeneration = 7,
                        Admitted = true,
                        State = MeshPeerState.Admitted,
                    }
                )
            );
        using var payload = Message.From(new byte[] { 1 });
        var error = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
            actorSend
                ? source
                    .SendToActorDirectAsync(
                        actor,
                        [payload],
                        SendFlags.None,
                        CancellationToken.None
                    )
                    .AsTask()
                : source
                    .SendToSpotDirectAsync(
                        "source-spot",
                        target,
                        "authority-spot",
                        1,
                        [payload],
                        SendFlags.None,
                        default,
                        CancellationToken.None
                    )
                    .AsTask()
        );
        Assert.Equal(
            hasAuthority
                ? ZlinkSubmitException.ErrorCode.NotConnected
                : ZlinkSubmitException.ErrorCode.NotFound,
            error.Result
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InfrastructureAdmission_WaitsForAuthorityLifecycleDescriptor(bool olderPeer)
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(InfrastructureAdmission_WaitsForAuthorityLifecycleDescriptor)
            )
        )
            return;
        var time = new ControllableTimeProvider();
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("descriptor-source"));
        await using var target = NewNode(native, "descriptor-target", deadlineTimeProvider: time);
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://descriptor-source-{suffix}");
        var endpoint = $"inproc://descriptor-target-{suffix}";
        target.SetBind(endpoint);
        var generation = target.Status().LifecycleGeneration;
        var creates = new RecordingActorCreateOperationTarget("mesh");
        target.SetActorCreateOperationTarget(creates);
        var completed = new TaskCompletionSource<MeshReceiveRecord>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetCompletionHandlerCore(
            (record, parts) =>
            {
                Assert.Empty(parts);
                completed.TrySetResult(record);
                return true;
            }
        );
        source.Start();
        target.Start();
        if (olderPeer)
            await source._lane.RunAsync(() =>
                source._peersByRid.Add(
                    target.RoutingId,
                    new ZLinkMeshPeer(1)
                    {
                        RoutingId = target.RoutingId,
                        LifecycleGeneration = generation == 1UL ? 2UL : 1UL,
                        Admitted = true,
                        State = MeshPeerState.Admitted,
                    }
                )
            );
        var timeout = TimeSpan.FromSeconds(2);
        var reservation = new ObjectReservationFence(
            "descriptor-reservation",
            "descriptor-store",
            11,
            13,
            target.RoutingId,
            generation,
            "descriptor-owner",
            7,
            1
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                "descriptor-actor",
                "Sample.Actor",
                reservation,
                checked((ulong)time.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()),
                out var operation,
                timeout
            )
        );
        Assert.False(completed.Task.IsCompleted);
        Assert.Equal(0, creates.CreateCount);
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        Assert.Equal(1, source.PendingOperationCount);
        // Discovery publishes the authority-selected lifecycle through its normal API.
        source.SetPeerExpectation(
            target.RoutingId,
            endpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            generation
        );
        source.ConnectPeer(endpoint, target.RoutingId);
        var completion = await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(operation, completion.OperationId);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(1, creates.CreateCount);
        Assert.Equal(1, context.NativeRequests);
        Assert.Single(context.Submissions);
        Assert.Equal(0, source.PendingOperationCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NativeSessionBind_AbsentDescriptorPreservesTerminalWithoutSubmission(
        bool authorityChanged
    )
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(NativeSessionBind_AbsentDescriptorPreservesTerminalWithoutSubmission)
            )
        )
            return;
        var time = new ControllableTimeProvider();
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("absent-bind-source"));
        await using var target = NewNode(native, "absent-bind-target", deadlineTimeProvider: time);
        var attempts = 0;
        target.SetBoundSessionBindHandler(
            (_, _, _, reply, _) =>
            {
                Interlocked.Increment(ref attempts);
                reply(RequestResult.Ok, 0, null);
                return ValueTask.CompletedTask;
            }
        );
        source.Start();
        target.Start();
        var endpoint = $"inproc://absent-bind-{Guid.NewGuid():N}";
        if (authorityChanged)
            source.SetPeerExpectation(
                target.RoutingId,
                endpoint,
                ZLinkServiceSecurityIdentity.Plaintext,
                target.Status().LifecycleGeneration
            );
        var timeout = TimeSpan.FromSeconds(2);
        var request = source
            .BindBoundSessionAsync(
                CanonicalBindRequest(target.RoutingId, target.Status().LifecycleGeneration),
                timeout,
                CancellationToken.None
            )
            .AsTask();
        Assert.False(request.IsCompleted);
        Assert.Equal(0, attempts);
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        if (authorityChanged)
            source.RemovePeerExpectation(target.RoutingId, endpoint);
        else
            time.AdvanceMonotonic(timeout);
        var failure = await Record.ExceptionAsync(() => request.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        var error = Assert.IsType<ZLinkFrameworkException>(failure);
        Assert.Equal(
            authorityChanged
                ? ZLinkFrameworkErrorKind.Unavailable
                : ZLinkFrameworkErrorKind.DeadlineExceeded,
            error.Kind
        );
        Assert.Equal(0, attempts);
        Assert.Equal(0, source.PendingOperationCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NativeSessionBind_OtherGenerationAdmittedPeerPreservesTerminalWithoutSubmission(
        bool authorityChanged
    )
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(
                    NativeSessionBind_OtherGenerationAdmittedPeerPreservesTerminalWithoutSubmission
                )
            )
        )
            return;
        var time = new ControllableTimeProvider();
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var context = new MeshNodeShutdownSealTests.CanonicalRequestContext(native);
        await using var source = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: time,
            receivePollerFactory: () =>
                new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                    Systems.Zlink.Zlink.CreatePoller()
                )
        );
        source.SetRoutingId(RoutingId.From("other-generation-bind-source"));
        await using var target = NewNode(
            native,
            "other-generation-bind-target",
            deadlineTimeProvider: time
        );
        var attempts = 0;
        target.SetBoundSessionBindHandler(
            (_, _, _, reply, _) =>
            {
                Interlocked.Increment(ref attempts);
                reply(RequestResult.Ok, 0, null);
                return ValueTask.CompletedTask;
            }
        );
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://other-generation-source-{suffix}");
        var endpoint = $"inproc://other-generation-target-{suffix}";
        target.SetBind(endpoint);
        source.Start();
        var olderGeneration = target.Status().LifecycleGeneration;
        var targetGeneration = olderGeneration == 1UL ? 2UL : 1UL;
        source.SetPeerExpectation(
            target.RoutingId,
            endpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            olderGeneration
        );
        source.ConnectPeer(endpoint, target.RoutingId);
        await source._lane.RunAsync(() =>
            source._peersByRid.Add(
                target.RoutingId,
                new ZLinkMeshPeer(1)
                {
                    RoutingId = target.RoutingId,
                    LifecycleGeneration = olderGeneration,
                    Admitted = true,
                    State = MeshPeerState.Admitted,
                }
            )
        );
        if (authorityChanged)
            source.SetPeerExpectation(
                target.RoutingId,
                endpoint,
                ZLinkServiceSecurityIdentity.Plaintext,
                targetGeneration
            );
        var timeout = TimeSpan.FromSeconds(2);
        var request = source
            .BindBoundSessionAsync(
                CanonicalBindRequest(target.RoutingId, targetGeneration),
                timeout,
                CancellationToken.None
            )
            .AsTask();
        Assert.False(request.IsCompleted);
        Assert.Equal(0, attempts);
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        if (authorityChanged)
        {
            source.RemovePeerExpectation(target.RoutingId, endpoint);
            Assert.True(
                await source._lane.RunAsync(() =>
                    source._peersByRid.TryGetValue(target.RoutingId, out var peer)
                    && peer.Admitted
                    && peer.LifecycleGeneration == olderGeneration
                )
            );
        }
        else
        {
            time.AdvanceMonotonic(timeout);
        }
        var failure = await Record.ExceptionAsync(() => request.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(0, context.NativeRequests);
        Assert.Empty(context.Submissions);
        var error = Assert.IsType<ZLinkFrameworkException>(failure);
        Assert.Equal(
            authorityChanged
                ? ZLinkFrameworkErrorKind.Unavailable
                : ZLinkFrameworkErrorKind.DeadlineExceeded,
            error.Kind
        );
        Assert.Equal(0, attempts);
        Assert.Equal(0, source.PendingOperationCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NativeSessionBind_UsesIngressLifecycleWhenPeerChanges(bool retirePeer)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        await using var node = new ZLinkManagedMeshNode(context, "mesh", peersByRid: peers);
        node.SetRoutingId(RoutingId.From("bind-ingress-target"));
        var replyToken = await CaptureCompletedBindRequestTokenAsync(context);
        var sourceRid = RoutingId.From("bind-ingress-source");
        const ulong ingressGeneration = 17;
        const ulong routeGeneration = 23;
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = sourceRid,
            LifecycleGeneration = ingressGeneration,
            RouteGeneration = routeGeneration,
            State = MeshPeerState.Admitted,
            Admitted = true,
            Admission = new ZLinkServiceWireCodec.AdmissionRecord(
                "mesh",
                ZLinkServiceSecurityIdentity.Plaintext,
                "inproc://bind-ingress",
                ingressGeneration,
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
        };
        peers.Add(sourceRid, peer);
        Assert.True(
            node.TryClaimIngressSource(
                sourceRid,
                routeGeneration,
                WireCommand.BoundSessionBind,
                out var sourceGeneration
            )
        );
        Assert.Equal(ingressGeneration, sourceGeneration);
        node.SetBoundSessionBindHandler(
            (_, generation, _, reply, _) =>
            {
                if (generation != ingressGeneration)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "The bind lost its ingress lifecycle."
                    );
                reply(RequestResult.Ok, 0, null);
                return ValueTask.CompletedTask;
            }
        );
        var terminal = new CapturedBindReply();
        InvokeBindControl(
            node,
            sourceRid,
            sourceGeneration,
            replyToken,
            terminal,
            () =>
            {
                if (retirePeer)
                    peers.Remove(sourceRid);
                else
                {
                    peer.LifecycleGeneration = 19;
                    peer.RouteGeneration = 29;
                    peer.Admission = peer.Admission!.Value with { LifecycleGeneration = 19 };
                }
            }
        );
        var reply = await terminal.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            (Pb.RequestTerminalResult.Ok, Pb.FrameworkErrorCode.Unspecified),
            (reply.TerminalResult, reply.FailureCode)
        );
    }

    [Theory]
    [InlineData(ZLinkDiagnosticsLevel.Normal)]
    [InlineData(ZLinkDiagnosticsLevel.Off)]
    public async Task NativeSessionBind_FailurePreservesOriginalExceptionInFlow(
        ZLinkDiagnosticsLevel level
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = NewNode(context, "bind-failure-target");
        var replyToken = await CaptureCompletedBindRequestTokenAsync(context);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(level);
        node.SetFlowTracer(new ZLinkMessageFlowTracer(options));
        var events = new ConcurrentQueue<Activity>();
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                events.Enqueue(activity);
                if (Equals(activity.GetTagItem("packet_name"), "BoundSessionBind"))
                    observed.TrySetResult();
            },
        };
        ActivitySource.AddActivityListener(listener);
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            captureEnabled: true
        );
        var flowId = ZLinkFlowContext.Current!.Value.FlowId;
        var cause = new InvalidOperationException("original bound-session cause");
        node.SetBoundSessionBindHandler((_, _, _, _, _) => ValueTask.FromException(cause));
        var terminal = new CapturedBindReply();
        var sourceRid = RoutingId.From("bind-failure-source");
        InvokeBindControl(node, sourceRid, 17, replyToken, terminal);
        var reply = await terminal.Completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(Pb.RequestTerminalResult.InternalError, reply.TerminalResult);
        var failures = events.Where(item =>
            Equals(item.GetTagItem("event_id"), "zlink.message_flow")
            && Equals(item.GetTagItem("packet_name"), "BoundSessionBind")
        );
        if (level == ZLinkDiagnosticsLevel.Off)
        {
            Assert.Empty(failures);
            return;
        }
        await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.Single(failures);
        Assert.Equal("replied", failure.GetTagItem("phase"));
        Assert.Equal("failed", failure.GetTagItem("outcome"));
        Assert.Equal("stream", failure.GetTagItem("surface"));
        Assert.Equal("control", failure.GetTagItem("message_kind"));
        Assert.Equal(nameof(InvalidOperationException), failure.GetTagItem("error_type"));
        Assert.Equal(cause.Message, failure.GetTagItem("error_message"));
        Assert.Equal("bind-actor", failure.GetTagItem("actor_id"));
        Assert.Equal(sourceRid.ToHex(), failure.GetTagItem("source_rid"));
        Assert.Equal(node.RoutingId.ToHex(), failure.GetTagItem("target_rid"));
        Assert.Equal(flowId, failure.GetTagItem("flow_id"));
    }

    [Theory]
    [InlineData(false, 17UL, true)]
    [InlineData(false, 19UL, false)]
    [InlineData(true, 17UL, true)]
    [InlineData(true, 19UL, false)]
    public async Task NativeSessionNotification_FenceUsesIngressLifecycle(
        bool replaced,
        ulong wireGeneration,
        bool accepted
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var peers = new Dictionary<RoutingId, ZLinkMeshPeer>();
        await using var node = new ZLinkManagedMeshNode(context, "mesh", peersByRid: peers);
        node.SetRoutingId(RoutingId.From("notification-ingress-target"));
        var source = RoutingId.From("notification-ingress-source");
        var localGeneration = node.Status().LifecycleGeneration;
        peers.Add(source, new ZLinkMeshPeer(1) { LifecycleGeneration = 19 });
        var valid = replaced
            ? node.IsValidBoundSessionReplacedSource(
                source,
                17UL,
                new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
                    new("bind-actor", 1, source, wireGeneration, 3, 5),
                    new(
                        node.RoutingId,
                        localGeneration,
                        "bind-owner",
                        7,
                        RoutingId.From("bind-session"),
                        1
                    )
                )
            )
            : node.IsValidMessageFollowSource(
                source,
                17UL,
                new ZLinkServiceWireCodec.MessageFollowRecord(
                    new(1, "bind-actor", 1, source, wireGeneration, 3, 5),
                    new(1, "bind-actor", 1, node.RoutingId, localGeneration, 4, 7),
                    1,
                    0,
                    0,
                    new MeshOperationId(1, 2),
                    0
                )
            );
        Assert.Equal(accepted, valid);
    }

    private static void InvokeBindControl(
        ZLinkManagedMeshNode node,
        RoutingId source,
        ulong sourceGeneration,
        ReplyToken replyToken,
        CapturedBindReply reply,
        Action? beforeBind = null
    )
    {
        var request = CanonicalBindRequest(node.RoutingId, 7);
        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionBind(request);
        using var head = Message.From(encoded);
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(encoded, 1, out var wire, out _));
        Assert.True(
            ZLinkManagedMeshNode.MatchesIngressTransfer(
                wire.CommandCase,
                default,
                ReceivedMessageType.Request,
                hasReplyToken: replyToken != default
            )
        );
        var handled = node.ProcessInfrastructureControl(
            source,
            23UL,
            sourceGeneration,
            new[] { head },
            () =>
            {
                beforeBind?.Invoke();
                return reply;
            },
            null!,
            wire
        );
        Assert.True(handled);
    }

    private static async Task<ReplyToken> CaptureCompletedBindRequestTokenAsync(IContext context)
    {
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();
        var endpoint = $"inproc://bind-control-token-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using var driver = new TestCompletionPollerDriver(dealer);
        using var request = Message.From("bind-token");
        var submission = dealer.Request().Message(request).Timeout(TimeSpan.FromSeconds(5)).Async();
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        var token = Assert.IsType<ReplyToken>(received.ReplyToken);
        using var response = Message.From("bound");
        received.Reply().Message(response).Submit();
        var parts = await submission.Reply.WaitAsync(TimeSpan.FromSeconds(5));
        foreach (var part in parts)
            part.Dispose();
        return token;
    }

    private sealed class CapturedBindReply : ReplyOperation, ReplySubmitOperation
    {
        private readonly List<Message> _parts = [];
        internal TaskCompletionSource<Pb.Reply> Completed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ReplySubmitOperation Message(Message message)
        {
            _parts.Add(message);
            return this;
        }

        public void Submit()
        {
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
                    Assert.Single(_parts).AsReadOnlySpan(),
                    Pb.MeshOperationKind.StreamBind,
                    out var reply
                )
            );
            Completed.TrySetResult(reply);
        }
    }

    [Fact]
    public async Task NativeSessionBind_IntentRemovalEndsWithoutWaitingForDeadline()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var deadlineTime = new ControllableTimeProvider();
        await using var source = NewNode(
            context,
            "bind-intent-source",
            deadlineTimeProvider: deadlineTime
        );
        var target = RoutingId.From("bind-intent-target");
        var endpoint = $"inproc://bind-intent-{Guid.NewGuid():N}";
        source.SetPeerExpectation(target, endpoint, ZLinkServiceSecurityIdentity.Plaintext, 7);
        source.Start();
        var request = source
            .BindBoundSessionAsync(
                CanonicalBindRequest(target, 7),
                TimeSpan.FromSeconds(2),
                CancellationToken.None
            )
            .AsTask();
        Assert.False(request.IsCompleted);
        source.RemovePeerExpectation(target, endpoint);
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            request.WaitAsync(TimeSpan.FromSeconds(1))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
    }

    [Fact]
    public async Task NativeDurablePending_ImmediateIntentRemovalPublishesTerminal()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var deadlineTime = new ControllableTimeProvider();
        await using var source = NewNode(
            context,
            "bind-pending-source",
            deadlineTimeProvider: deadlineTime
        );
        var target = RoutingId.From("bind-pending-target");
        var endpoint = $"inproc://bind-pending-{Guid.NewGuid():N}";
        source.SetPeerExpectation(target, endpoint, ZLinkServiceSecurityIdentity.Plaintext, 7);
        source.Start();
        var reservation = new ObjectReservationFence(
            "bind-reservation",
            "bind-store",
            11,
            13,
            target,
            7,
            "bind-owner",
            17,
            1
        );
        // Intent retirement fixes the outcome immediately; the durable owner
        // publishes its record asynchronously. Keep the deadline clock frozen
        // and wait for that record's ready edge before consuming it.
        var completionReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetReadyHandler(domains =>
        {
            completionReady.TrySetResult();
            return domains;
        });
        var timeout = TimeSpan.FromSeconds(2);
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target,
                "pending-actor",
                "Sample.Actor",
                reservation,
                checked((ulong)deadlineTime.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()),
                out var operation,
                timeout
            )
        );
        source.RemovePeerExpectation(target, endpoint);
        await completionReady.Task.WaitAsync(timeout);
        var completion = Assert.Single(
            DrainRecords(source),
            record => record.OperationId == operation && record.Kind == MeshRecordKind.Completion
        );
        Assert.Equal((int)RequestResult.NotConnected, completion.TerminalResult);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NativeSessionBind_WaitsForAdmissionAndConsumesOneTerminal(bool rejected)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "bind-source");
        await using var target = NewNode(context, "bind-target");
        var suffix = Guid.NewGuid().ToString("N");
        source.SetBind($"inproc://bind-source-{suffix}");
        var endpoint = $"inproc://bind-target-{suffix}";
        target.SetBind(endpoint);
        source.Start();
        target.Start();
        var attempts = 0;
        target.SetBoundSessionBindHandler(
            (sourceRid, generation, binding, reply, cancellationToken) =>
            {
                attempts++;
                Assert.Equal(source.RoutingId, sourceRid);
                Assert.NotEqual(0UL, generation);
                Assert.Equal("bind-actor", binding.Actor.ActorId);
                if (rejected)
                    return ValueTask.FromException(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "terminal rejection"
                        )
                    );
                reply(RequestResult.Ok, 0, null);
                return ValueTask.CompletedTask;
            }
        );
        var request = source
            .BindBoundSessionAsync(
                CanonicalBindRequest(target.RoutingId, target.Status().LifecycleGeneration),
                TimeSpan.FromSeconds(2),
                CancellationToken.None
            )
            .AsTask();
        Assert.False(request.IsCompleted);
        source.ConnectPeer(endpoint, target.RoutingId);
        if (rejected)
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        else
        {
            var accepted = await request;
            Assert.NotNull(accepted);
            Assert.Equal(1UL, accepted.BindingGeneration);
            Assert.Equal(3UL, accepted.AuthorityOwnerGeneration);
        }
        Assert.Equal(1, attempts);
        using var ready = new MeshReadyBatch();
        target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        Assert.Equal(0, ready.Count);
    }

    private static Pb.BoundSessionBind CanonicalBindRequest(RoutingId target, ulong generation) =>
        new()
        {
            Correlation = 1,
            Actor = new()
            {
                ActorId = "bind-actor",
                ActorObjectGeneration = 1,
                TargetNodeRid = ByteString.CopyFrom(target.ToBytes()),
                TargetNodeGeneration = generation,
                ExpectedAuthorityOwnerGeneration = 3,
                ExpectedOwnerLeaseGeneration = 5,
            },
            SessionRid = ByteString.CopyFrom(RoutingId.From("bind-session").ToBytes()),
            Binding = new() { Case1 = new() { BindingGeneration = 1 } },
        };
}
