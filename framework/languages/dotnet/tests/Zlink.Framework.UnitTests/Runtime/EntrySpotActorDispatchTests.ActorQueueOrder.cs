// SPDX-License-Identifier: Elastic-2.0

using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

// Actor model §"FIFO": one Actor runs the work it accepted in acceptance order, whichever
// ingress accepted it. Handler turn §7: an Actor has one application queue.
public sealed partial class EntrySpotActorDispatchTests
{
    private static readonly TimeSpan ActorQueueWait = TimeSpan.FromSeconds(10);
    private static readonly string[] QueuedPushes = ["p1", "p2", "p3", "p4", "p5"];

    [Theory]
    [InlineData(null, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task ActorQueue_StreamRequestRunsAfterEveryEarlierPush(
        ZLinkUserSpotExecutionMode? mode,
        bool receivedByUserSpot
    )
    {
        await using var actor = await StartActorQueueAsync(mode, receivedByUserSpot);
        await actor.HoldAsync();
        foreach (var value in QueuedPushes)
            await actor.PushAsync(value);

        var request = actor.RelayAsync("ask", "ask", request: true);
        await EventuallyAsync(() => actor.State._dispatchMailbox.PendingRequestCount == 1);
        actor.Release();

        await actor.RanAsync([.. QueuedPushes, "ask"]);
        await request.WaitAsync(ActorQueueWait);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task ActorQueue_PushRunsAfterEveryEarlierStreamSend(
        ZLinkUserSpotExecutionMode? mode,
        bool receivedByUserSpot
    )
    {
        await using var actor = await StartActorQueueAsync(mode, receivedByUserSpot);
        await actor.HoldAsync();
        string[] sends = ["s1", "s2", "s3", "s4", "s5"];
        foreach (var value in sends)
            await actor.RelayAsync("second", value, request: false).WaitAsync(ActorQueueWait);

        await actor.PushAsync("push");
        actor.Release();

        await actor.RanAsync([.. sends, "push"]);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_SealKeepsQueuedPushesAheadOfLaterArrivals_AndEachRunsOnce(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        await using var actor = await StartActorQueueAsync(mode);
        await actor.HoldAsync();
        foreach (var value in QueuedPushes)
            await actor.PushAsync(value);

        actor.State.Handoff.BeginCapture();
        await actor.PushAsync("late");
        actor.Release();

        string[] accepted = [.. QueuedPushes, "late"];
        await EventuallyAsync(() => actor.State.Handoff.SnapshotFrames().Count == accepted.Length);
        Assert.Equal(accepted, CapturedValues(actor.State));
        await actor.RanAsync([]);

        await actor
            .Runtime.RestoreStandaloneActorRelocationSourceAsync(actor.State, "entry")
            .AsTask()
            .WaitAsync(ActorQueueWait);
        await actor.RanAsync(accepted);
    }

    [Theory]
    [InlineData("executed")]
    [InlineData("batch")]
    [InlineData("rejected")]
    [InlineData("closed-before-arrival")]
    [InlineData("closed-while-queued")]
    [InlineData("ownership-lost-while-queued")]
    [InlineData("moved-by-seal")]
    [InlineData("runtime-stopped")]
    public async Task ActorQueue_ReturnsPayloadLeaseAndPermitOnce(string terminal)
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(null);
        var idleOperations = actor.Runtime.SnapshotOperationAdmissions().ActiveCount;
        var payload = new CountingOwner();
        var bodies = new List<Message>();
        var queued = terminal is not ("executed" or "rejected" or "closed-before-arrival");
        if (queued)
            await actor.HoldAsync();
        if (terminal == "rejected")
            actor.Pump.RequestStop();
        Task? closed = null;
        if (terminal == "closed-before-arrival")
            closed = actor.State.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask();

        await actor.PushAsync(
            terminal == "batch" ? ["p1", "p2"] : ["p1"],
            new ZLinkApplicationJobQueueRecordOwner(payload, await AcquireQueuedPermitAsync(jobs)),
            bodies
        );
        if (queued)
        {
            Assert.Equal(0, payload.Disposed);
            Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);
        }
        if (terminal == "closed-while-queued")
            closed = actor.State.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask();
        if (terminal == "ownership-lost-while-queued")
            actor.State.FenceRuntimeGeneration(ZLinkObjectExecutionStatus.OwnershipLost);
        if (terminal == "moved-by-seal")
            actor.State.Handoff.BeginCapture();
        else if (terminal == "runtime-stopped")
            closed = actor.Runtime.ForceStopAsync(CancellationToken.None).AsTask();
        else
            actor.Release();

        // A moved push returns everything while the handler ahead of it still runs.
        await EventuallyAsync(() =>
            payload.Disposed != 0
            && bodies.All(MessageTestAssertions.IsDisposed)
            && jobs.GetStatus().PermitsInUse == 0
        );
        if (closed is not null)
            await closed.WaitAsync(ActorQueueWait);
        actor.Release();
        if (terminal != "runtime-stopped")
            await EventuallyAsync(() =>
                actor.Runtime.SnapshotOperationAdmissions().ActiveCount == idleOperations
            );
        Assert.Equal(1, payload.Disposed);
        Assert.Equal(0UL, jobs.GetStatus().QueuedApplicationJobs);
        Assert.Equal(
            terminal switch
            {
                "executed" => 1,
                "batch" => 2,
                _ => 0,
            },
            actor.Probe.Events.Count(value => value.StartsWith("actor-a:p"))
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_PushPermitStaysQueuedUntilItsOwnHandlerStarts(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(mode);
        var queuedAtStart = new List<(string Value, ulong Queued)>();
        actor.Probe.HandlerStarted = value =>
            queuedAtStart.Add((value, jobs.GetStatus().QueuedApplicationJobs));
        await actor.HoldAsync();
        foreach (var value in new[] { "p1", "p2" })
            await actor.PushAsync(
                [value],
                new ZLinkApplicationJobQueueRecordOwner(null, await AcquireQueuedPermitAsync(jobs))
            );

        // The first handler still runs; neither queued push may have returned its permit.
        Assert.Equal(2UL, jobs.GetStatus().QueuedApplicationJobs);
        actor.Release();
        await actor.RanAsync(["p1", "p2"]);

        Assert.Equal(["first", "p1", "p2"], queuedAtStart.Select(static start => start.Value));
        Assert.True(queuedAtStart[1].Queued >= 1, "p2 returned its permit before its handler.");
        if (mode is null)
            Assert.Equal([0UL, 1UL, 0UL], queuedAtStart.Select(static start => start.Queued));
        await EventuallyAsync(() => jobs.GetStatus().PermitsInUse == 0);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task ActorQueue_ForcedStopRunsNoQueuedPush_AndReturnsEachOnce(
        ZLinkUserSpotExecutionMode? mode
    )
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(mode);
        await actor.HoldAsync();
        var payloads = QueuedPushes.Select(static _ => new CountingOwner()).ToArray();
        for (var index = 0; index < payloads.Length; index++)
            await actor.PushAsync(
                [QueuedPushes[index]],
                new ZLinkApplicationJobQueueRecordOwner(
                    payloads[index],
                    await AcquireQueuedPermitAsync(jobs)
                ),
                request: true
            );

        await actor
            .Runtime.ForceStopAsync(CancellationToken.None)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(30));

        // The stop joins the Actor queue, so every push has ended when it returns.
        Assert.All(payloads, static payload => Assert.Equal(1, payload.Disposed));
        await EventuallyAsync(() => jobs.GetStatus().PermitsInUse == 0);
        Assert.DoesNotContain(actor.Probe.Events, value => value.StartsWith("actor-a:p"));
    }

    [Fact]
    public async Task ActorQueue_SpotWideMembersAndSpotWorkDoNotWaitForEachOther()
    {
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.SpotWide);
        var spot = actor.State.LiveActivation!;
        var locations = actor.Runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        var otherRef = await CreateTrackedLocalActorOwnershipAsync(
            locations.Store,
            locations.OwnerToken,
            actor.Runtime.Services.GetRequiredService<ZLinkLocationLifecycle>().ActorOwnership,
            new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-b", 1),
            CancellationToken.None
        );
        var other = RegisterProbeActor(actor.Runtime, otherRef);
        Assert.True(
            (await spot.JoinActorAsync(other, ZLinkMessage.Empty, CancellationToken.None)).Accepted
        );
        await actor.HoldAsync();
        await actor.PushAsync("p1");
        await actor.PushAsync(["b1"], target: otherRef);
        var spotWork = spot
            ._serial.ExecuteAsync(
                (_, _) =>
                {
                    actor.Probe.Events.Enqueue("spot");
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            )
            .AsTask();
        await actor.PushAsync("p2");
        actor.Release();

        await spotWork.WaitAsync(ActorQueueWait);
        await actor.Probe.ActorBStarted.Task.WaitAsync(ActorQueueWait);
        await EventuallyAsync(() => actor.Probe.Events.Count == 6);
        Assert.Equal(
            ["actor-a:p1:start", "actor-a:p2:start"],
            actor.Probe.Events.Where(value => value.StartsWith("actor-a:p"))
        );
    }

    // While the host drains, a Session disconnect still runs in the Actor turn and other work ends
    // with ShuttingDown (host relocation §15). The arrival returns its resources at its last end.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ActorQueue_DrainingArrivalRunsItsDisconnectAndRefusesTheRest(
        bool disconnectFirst
    )
    {
        using var jobs = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 8, 8)
        );
        await using var actor = await StartActorQueueAsync(ZLinkUserSpotExecutionMode.PerActor);
        await actor.HoldAsync();
        var disconnected = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var refused = new ConcurrentQueue<ZLinkFrameworkErrorKind?>();
        var payload = new CountingOwner();
        var disconnect = actor.DirectRequestParts("", disconnected.Enqueue);
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
            ZlinkStreamMetadata.Empty
        );
        // The Session binding of the fixture: owner "entry-node", both generations 1.
        var binding = ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
            actor.Node.RoutingId,
            1,
            1
        );
        ZLinkBackendActorPart[] control =
        [
            disconnect[0] with
            {
                Message = Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            },
            disconnect[1] with
            {
                Message = Message.From(binding),
            },
        ];
        var ask = actor.DirectRequestParts("ask", refused.Enqueue);
        actor.Runtime.DrainAdmission.ClaimShutdown();

        await actor.PushPartsAsync(
            disconnectFirst ? [.. control, .. ask] : [.. ask, .. control],
            new ZLinkApplicationJobQueueRecordOwner(payload, await AcquireQueuedPermitAsync(jobs))
        );

        await EventuallyAsync(() => !refused.IsEmpty);
        Assert.Equal([ZLinkFrameworkErrorKind.ShuttingDown], refused);
        Assert.Empty(disconnected);
        Assert.Equal(0, payload.Disposed);
        Assert.Equal(1UL, jobs.GetStatus().PermitsInUse);
        actor.Release();
        await EventuallyAsync(() => payload.Disposed != 0 && jobs.GetStatus().PermitsInUse == 0);
        Assert.Null(Assert.Single(disconnected));
        Assert.Contains("disconnect", actor.Probe.Events);
        Assert.DoesNotContain("actor-a:ask:start", actor.Probe.Events);
        Assert.Equal(1, payload.Disposed);
    }

    private static string[] CapturedValues(ZLinkActorRuntimeState state) =>
        [
            .. state
                .Handoff.SnapshotFrames()
                .OrderBy(static frame => frame.ArrivalIndex)
                .Select(static frame => JsonSerializer.Deserialize<string>(frame.Body)!),
        ];

    // The mesh marks the permit of a record when it puts the record in the owner's mailbox.
    private static async Task<ZLinkApplicationJobQueueLease> AcquireQueuedPermitAsync(
        ZLinkApplicationJobQueue jobs
    )
    {
        var permit = await jobs.AcquireAsync(default, ZLinkApplicationJobOrigin.Remote);
        permit.MarkQueued();
        return permit;
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(ActorQueueWait);
        while (!condition())
            await Task.Delay(5, timeout.Token);
    }

    private async Task<ActorQueueHost> StartActorQueueAsync(
        ZLinkUserSpotExecutionMode? mode,
        bool receivedByUserSpot = false,
        CapturingMessageFlowObserver? observer = null
    )
    {
        var probe = new DispatchProbe();
        var node = new CapturingSpotNode();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(
            probe,
            observer,
            userSpotMode: mode,
            spotNode: node
        );
        return new ActorQueueHost(runtime, bound, state, probe, node, receivedByUserSpot);
    }

    /// <summary>One Actor with its two ingresses: a push from the mesh and a STREAM relay.</summary>
    private sealed class ActorQueueHost : IAsyncDisposable
    {
        private readonly ZLinkSessionActor _bound;
        private readonly ZLinkBackendActorRef _actorRef;
        private readonly ZLinkRuntimeTaskRunner _runner;
        private readonly CapturingSpot _ingress;
        private ulong _nextRequestId = 100;
        private ulong _sessionSequence;

        internal ActorQueueHost(
            ZLinkFrameworkRuntime runtime,
            ZLinkSessionActor bound,
            ZLinkActorRuntimeState state,
            DispatchProbe probe,
            CapturingSpotNode node,
            bool receivedByUserSpot
        )
        {
            Runtime = runtime;
            _bound = bound;
            State = state;
            Probe = probe;
            Node = node;
            _actorRef = state.NativeActorRef!.Value;
            _runner = new ZLinkRuntimeTaskRunner(runtime.ErrorSink, CancellationToken.None);
            Pump = new ZLinkEntrySpotDispatchPump(runtime, null, _runner, "entry");
            _ingress = receivedByUserSpot
                ? (CapturingSpot)state.LiveActivation!.NativeSpot
                : new CapturingSpot();
            if (!receivedByUserSpot)
                Pump.Attach(_ingress);
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal ZLinkActorRuntimeState State { get; }
        internal DispatchProbe Probe { get; }
        internal CapturingSpotNode Node { get; }
        internal ZLinkEntrySpotDispatchPump Pump { get; }

        /// <summary>Starts the handler that keeps the Actor turn until <see cref="Release"/>.</summary>
        internal async Task HoldAsync()
        {
            await RelayAsync("first", "first", request: false).WaitAsync(ActorQueueWait);
            await Probe.ActorAFirstStarted.Task.WaitAsync(ActorQueueWait);
        }

        internal void Release() => Probe.ReleaseActorAFirst.TrySetResult();

        /// <summary>Completes when every accepted record of the Actor FIFO has ended.</summary>
        internal Task IdleAsync() =>
            State._dispatchMailbox._queue.ApplicationDrained.WaitAsync(ActorQueueWait);

        internal Task RestoreAsync() =>
            Runtime
                .RestoreStandaloneActorRelocationSourceAsync(State, "entry")
                .AsTask()
                .WaitAsync(ActorQueueWait);

        internal IReadOnlyList<ZLinkActorHandoffFrame> CutOver(int committedFrameCount) =>
            State.Handoff.CutoverCaptureToMessageFollow(
                committedFrameCount,
                _actorRef,
                // The node's own rid keeps the relay on the captured backend path.
                _actorRef with
                {
                    Generation = _actorRef.Generation + 1,
                },
                "entry",
                sourceNodeGeneration: 1,
                targetNodeGeneration: 2,
                sourceAuthorityOwnerGeneration: 1,
                targetAuthorityOwnerGeneration: 2,
                sourceOwnerLeaseGeneration: 1,
                targetOwnerLeaseGeneration: 2,
                TimeSpan.FromMinutes(5)
            );

        /// <summary>The values that Message Follow relayed. Each frame has a header and a body.</summary>
        internal async Task RelayedAsync(string[] expected)
        {
            await EventuallyAsync(() => Node.MessageFollowParts.Count >= 2 * expected.Length);
            Assert.Equal(
                expected,
                Node.MessageFollowParts.Where(static part => !part.HasMore)
                    .Select(static part => JsonSerializer.Deserialize<string>(part.Payload)!)
            );
        }

        internal Task PushAsync(string value) => PushAsync([value]);

        internal Task PushAsync(
            string[] values,
            IDisposable? owner = null,
            List<Message>? bodies = null,
            bool request = false,
            ZLinkBackendActorRef? target = null
        )
        {
            var parts = PushParts(values, request, target);
            bodies?.AddRange(parts.Where(part => !part.More).Select(part => part.Message));
            return PushPartsAsync(parts, owner);
        }

        internal Task PushPartsAsync(ZLinkBackendActorPart[] parts, IDisposable? owner = null) =>
            _ingress
                .RaiseDispatch(
                    new ZLinkBackendSpotDispatchInfo(
                        ZLinkApplicationJobOrigin.Remote,
                        ZLinkBackendSpotDispatchEvent.ActorReadable,
                        ActorParts: parts,
                        ActorPayloadOwner: owner
                    )
                )
                .AsTask()
                .WaitAsync(ActorQueueWait);

        internal ZLinkBackendActorPart[] PushParts(
            string[] values,
            bool request = false,
            ZLinkBackendActorRef? target = null
        ) =>
            values
                .SelectMany(value =>
                    CreateActorRequestParts(
                        target ?? _actorRef,
                        request ? "ask" : "second",
                        value,
                        requestId: request ? _nextRequestId++ : 0,
                        flags: request ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind : 0,
                        sourceSessionRid: null,
                        kind: request ? ZlinkStreamMessageKind.Request : ZlinkStreamMessageKind.Send
                    )
                )
                // The seal holds only a direct frame with its complete source fence.
                .Select(part =>
                    request
                        ? part
                        : part with
                        {
                            SourceNodeGeneration = 1,
                            RouteContext = new(new MeshOperationId(1, 1), 0, 1, 1, 1),
                        }
                )
                .ToArray();

        /// <summary>A request that a seal can hold, unless its source generation is zero.</summary>
        internal ZLinkBackendActorPart[] DirectRequestParts(
            string value,
            Action<ZLinkFrameworkErrorKind?> replied,
            ulong sourceNodeGeneration = 1
        ) =>
            PushParts([value], request: true)
                .Select(part =>
                    part with
                    {
                        SourceNodeGeneration = sourceNodeGeneration,
                        RouteContext = part.RouteContext with
                        {
                            OperationId = new MeshOperationId(1, 1),
                        },
                        DirectReply = reply =>
                        {
                            var failure = Record.Exception(() =>
                                ZLinkActorReplyDecoder.DecodeTerminal(reply)
                            );
                            replied((failure as ZLinkFrameworkException)?.Kind);
                            return SubmitResult.Ok;
                        },
                    }
                )
                .ToArray();

        /// <summary>A STREAM request that another node's Session relays to this Actor.</summary>
        internal ZLinkBackendActorPart[] StreamRequestParts(
            string value,
            Action<ZLinkFrameworkErrorKind?> replied
        )
        {
            var session = _bound.Context.RoutingId!.Value;
            var sequence = ++_sessionSequence;
            return DirectRequestParts(value, replied)
                .Select(part =>
                    part with
                    {
                        SourceSessionRid = session,
                        RouteContext = part.RouteContext with
                        {
                            ReplyCapability = null,
                            IsBoundSessionRoute = true,
                            BoundSession = ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                                session,
                                1,
                                sequence
                            ),
                        },
                    }
                )
                .ToArray();
        }

        internal Task RelayAsync(string packet, string value, bool request)
        {
            var header = CreateHeader(packet) with { Codec = ZlinkStreamCodec.Json };
            if (request)
                header = header with
                {
                    Kind = ZlinkStreamMessageKind.Request,
                    Flags = ZlinkStreamHeaderFlags.HasRequestSeq,
                    RequestSeq = new ZlinkStreamRequestSeq(9),
                };
            // The reply of a request claims this dispatch, so only a send leaves it here.
            _bound.Context.EnterDispatch(header);
            try
            {
                return _bound.RelayAsync(ZLinkMessage.From(value)).AsTask();
            }
            finally
            {
                if (!request)
                    _bound.Context.ExitDispatch();
            }
        }

        /// <summary>The values handled after the holding handler, in execution order.</summary>
        internal async Task RanAsync(string[] expected)
        {
            await EventuallyAsync(() => Probe.Events.Count >= expected.Length + 2);
            Assert.Equal(
                [
                    "actor-a:first:start",
                    "actor-a:first:end",
                    .. expected.Select(static value => $"actor-a:{value}:start"),
                ],
                Probe.Events
            );
        }

        public async ValueTask DisposeAsync()
        {
            Release();
            Pump.RequestStop();
            await _runner.StopAsync();
            await Runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CountingOwner(Exception? failure = null) : IDisposable
    {
        private int _disposed;

        internal int Disposed => Volatile.Read(ref _disposed);

        public void Dispose()
        {
            Interlocked.Increment(ref _disposed);
            if (failure is not null)
                throw failure;
        }
    }

    private sealed class ActorQueueEntryRequestHandler(DispatchProbe probe)
        : IZLinkEntrySpotActorRequestHandler<ProbeEntrySpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            ProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            await probe.HandleSendAsync(actor, request, cancellationToken);
            return new ProbeReply(request);
        }
    }

    private sealed class ActorQueueSpotRequestHandler(DispatchProbe probe)
        : IZLinkSpotActorRequestHandler<SessionSendSpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            SessionSendSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            await probe.HandleSendAsync(actor, request, cancellationToken);
            return new ProbeReply(request);
        }
    }
}
