using System.Buffers.Binary;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using LegacyPhase = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec.RelocationPhase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Owned_actor_handler_has_the_same_context_and_yield_as_ordinary_ingress(
        bool owned,
        bool activationEndpoint
    )
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(OwnedContextSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var created = await runtime.GetOrCreateAsync<OwnedContextSpot>("owned-context-spot");
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            state.JoinSpot(activation);
            using var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    "owned-context",
                    "context",
                    requestId: 0,
                    flags: 0
                )
            );
            ZLinkActorReply? reply;
            if (owned)
            {
                reply = null;
                var pipeline = new ZLinkActorInboundPipeline(
                    runtime,
                    new ZLinkEntrySpotActorInboundEndpoint(runtime),
                    "entry"
                );
                var terminals = state.AdmitDurablePrefix([
                    new ZLinkActorDurableRecord(ct => new ValueTask(
                        activationEndpoint
                            ? activation.DispatchOwnedActorFrameAsync(
                                actorRef,
                                ZLinkActorHandoffFrames.Capture(frames[0], 0),
                                (_, result, _) =>
                                {
                                    reply = result;
                                    return ValueTask.CompletedTask;
                                },
                                ct
                            )
                            : pipeline.DispatchOwnedFrameAsync(
                                frames,
                                (_, result, _) =>
                                {
                                    reply = result;
                                    return ValueTask.CompletedTask;
                                },
                                ct
                            )
                    )),
                ]);
                await Task.WhenAll(terminals).WaitAsync(TimeSpan.FromSeconds(5));
            }
            else
            {
                var frame = frames[0];
                reply = await runtime.SubmitActorForReplyAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    false,
                    CancellationToken.None,
                    frame.SourceSessionRid
                );
            }
            Assert.NotNull(reply);
            Assert.Equal(ZlinkStreamMessageKind.Response, reply.Kind);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class OwnedContextSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<OwnedContextHandler, ProbeActor>("owned-context");
    }

    private sealed class OwnedContextHandler
        : IZLinkSpotActorRequestHandler<OwnedContextSpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            OwnedContextSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal(spot.Context.SpotId, ZLinkSpotAmbientContext.CurrentOrDefault?.SpotId);
            Assert.Equal(actor.ActorId, ZLinkApplicationExecutionContext.Current?.ActorId);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await spot
                    .Context.Outbound.RequestToSpot(spot.Context.SpotId, request)
                    .Async<ProbeReply>(cancellationToken)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
            var result = await spot.Context.RunCpuWorker(_ => request).Yield(cancellationToken);
            return new ProbeReply(result);
        }
    }

    [Theory]
    [InlineData("request", ZlinkStreamMessageKind.Response)]
    [InlineData("missing", ZlinkStreamMessageKind.Error)]
    public async Task Owned_fifo_request_invokes_the_handler_or_missing_reply_without_reentering(
        string packet,
        ZlinkStreamMessageKind expected
    )
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, packet, "owned", requestId: 0, flags: 0)
            );
            ZLinkActorReply? reply = null;
            var terminals = state.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(ct => new ValueTask(
                    pipeline.DispatchOwnedFrameAsync(
                        frames,
                        (_, result, _) =>
                        {
                            reply = result;
                            return ValueTask.CompletedTask;
                        },
                        ct
                    )
                )),
            ]);
            await Task.WhenAll(terminals).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(reply);
            Assert.Equal(expected, reply.Kind);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Theory]
    [InlineData(false, ZLinkDiagnosticsLevel.Detailed)]
    [InlineData(true, ZLinkDiagnosticsLevel.Detailed)]
    [InlineData(false, ZLinkDiagnosticsLevel.Errors)]
    [InlineData(true, ZLinkDiagnosticsLevel.Errors)]
    public async Task Owned_durable_send_without_a_handler_reports_one_dispatch_error(
        bool liveActivation,
        ZLinkDiagnosticsLevel diagnosticsLevel
    )
    {
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            observer,
            messageFlowMode: diagnosticsLevel,
            userSpotType: typeof(EmptyUserSpot)
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            if (liveActivation)
            {
                var created = await runtime.GetOrCreateAsync<EmptyUserSpot>("owned-send-spot");
                state.JoinSpot(GetSpotActivation(runtime, created.Spot.SpotId));
            }
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            const string packet = "owned-missing-send";
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    packet,
                    "owned",
                    requestId: 0,
                    flags: 0,
                    kind: ZlinkStreamMessageKind.Send
                )
            );
            var terminals = state.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(ct => new ValueTask(
                    pipeline.DispatchOwnedFrameAsync(frames, null, ct)
                )),
            ]);
            await Task.WhenAll(terminals).WaitAsync(TimeSpan.FromSeconds(5));
            var error = Assert.Single(
                observer.Events.Where(flow => flow.PacketName == packet && flow.Outcome == "failed")
            );
            Assert.Equal("actor", error.Surface);
            Assert.Equal("send", error.MessageKind);
            Assert.Equal("no_handler", error.Reason);
            Assert.Equal("drop", error.Action);
            Assert.Equal(actorRef.ActorId, error.ActorId);
            Assert.Equal("corr-1", error.CorrelationId);
            Assert.Equal(RoutingId.From("source-session").ToHex(), error.StreamSessionId);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class FifoActivationNode
        : CapturingSpotNode,
            IZLinkBackendSessionRelocationBarrier
    {
        internal Action? OnRoute { get; set; }

        public void SetSessionRelocationBarrierTarget(
            Zlink.Framework.Runtime.Service.ISessionRelocationBarrierTarget target
        ) { }

        public void CompleteSessionRelocation(Guid relocationId) { }

        public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask RouteSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken cancellationToken
        )
        {
            OnRoute?.Invoke();
            return ValueTask.CompletedTask;
        }
    }
}
