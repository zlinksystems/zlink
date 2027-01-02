using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Zlink.Framework.Tests.Common;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests : IAsyncLifetime
{
    private readonly Xunit.Abstractions.ITestOutputHelper _output;
    private readonly ConcurrentStack<IAsyncDisposable> _locationResources = new();

    public EntrySpotActorDispatchTests(Xunit.Abstractions.ITestOutputHelper output) =>
        _output = output;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        var failures = new ZLinkFailureCollector();
        while (_locationResources.TryPop(out var resource))
            await failures.CaptureAsync(resource.DisposeAsync);
        failures.ThrowIfAny();
    }

    [Theory]
    [InlineData(false, ZLinkDiagnosticsLevel.Off, false, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Off, false, true)]
    [InlineData(false, ZLinkDiagnosticsLevel.Off, true, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Off, true, true)]
    [InlineData(false, ZLinkDiagnosticsLevel.Errors, false, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Errors, false, true)]
    [InlineData(false, ZLinkDiagnosticsLevel.Errors, true, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Errors, true, true)]
    [InlineData(false, ZLinkDiagnosticsLevel.Normal, false, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Normal, false, true)]
    [InlineData(false, ZLinkDiagnosticsLevel.Normal, true, false)]
    [InlineData(false, ZLinkDiagnosticsLevel.Normal, true, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Off, false, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Off, false, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Off, true, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Off, true, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Errors, false, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Errors, false, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Errors, true, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Errors, true, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Normal, false, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Normal, false, true)]
    [InlineData(true, ZLinkDiagnosticsLevel.Normal, true, false)]
    [InlineData(true, ZLinkDiagnosticsLevel.Normal, true, true)]
    public async Task MissingActorSend_RecordsTerminalStaleTarget(
        bool disconnected,
        ZLinkDiagnosticsLevel diagnosticsLevel,
        bool metricsEnabled,
        bool replay
    )
    {
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            observer,
            diagnosticsLevel,
            includeActorFactory: false
        );
        var drops = new List<(long Count, Dictionary<string, object?> Tags)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    metricsEnabled
                    && instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.mesh_node.messages.dropped"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, count, tags, _) =>
                drops.Add((count, tags.ToArray().ToDictionary(tag => tag.Key, tag => tag.Value)))
        );
        listener.Start();
        try
        {
            var flowId = ZlinkStreamFlowId.Create();
            var packet = disconnected
                ? ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName
                : "missing-actor-send";
            // The Actor route and preserved reply route differ from the receiving Entry node.
            var replyActor = actorRef with
            {
                NodeRid = RoutingId.From("previous-source-node"),
            };
            using var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                actorRef,
                replyActor,
                RoutingId.From("message-source"),
                RoutingId.From("message-session"),
                0,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                new ZLinkBackendActorRouteContext(default, 0, 0, 0, 0),
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    packet,
                    ZlinkStreamMetadata.Empty,
                    CorrelationId: "terminal-correlation",
                    FlowId: flowId,
                    FlowOrigin: ZlinkStreamFlowOrigin.Inbound
                ),
                Message.From("payload"),
                requestSource: AcceptedRequestSource(RoutingId.From("message-source"))
            );
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var actor = RegisterProbeActor(runtime, actorRef);
            Assert.NotNull(state.Context);
            state.ClearAfterDestroy();
            Assert.Null(state.Actor);
            Assert.Null(state.Context);
            Assert.Null(state.Activation);
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            if (replay)
                await pipeline.DispatchOwnedFrameAsync(
                    new ZLinkSpotActorFrameBatch([frame]),
                    null,
                    default
                );
            else
                await pipeline.DispatchAsync(new ZLinkSpotActorFrameBatch([frame]), default);

            var errors = observer
                .Events.Where(flow => flow.PacketName == packet && flow.Outcome == "failed")
                .ToArray();
            Assert.Equal(diagnosticsLevel == ZLinkDiagnosticsLevel.Off ? 0 : 1, errors.Length);
            if (diagnosticsLevel != ZLinkDiagnosticsLevel.Off)
            {
                var error = Assert.Single(errors);
                Assert.Equal("actor", error.Surface);
                Assert.Equal("send", error.MessageKind);
                Assert.Equal("stale_target", error.Reason);
                Assert.Equal("drop", error.Action);
                Assert.Equal(actorRef.ActorId, error.ActorId);
                Assert.Equal("entry", error.MeshName);
                Assert.Equal(
                    diagnosticsLevel == ZLinkDiagnosticsLevel.Normal ? flowId : null,
                    error.FlowId
                );
                Assert.Equal(
                    diagnosticsLevel == ZLinkDiagnosticsLevel.Normal ? "inbound" : null,
                    error.FlowOrigin
                );
                Assert.Equal("terminal-correlation", error.CorrelationId);
            }
            if (diagnosticsLevel is ZLinkDiagnosticsLevel.Off or ZLinkDiagnosticsLevel.Errors)
                Assert.DoesNotContain(
                    observer.Events,
                    flow =>
                        flow.PacketName == packet
                        && (flow.FlowId is not null || flow.FlowOrigin is not null)
                );
            Assert.Equal(metricsEnabled ? 1 : 0, drops.Sum(drop => drop.Count));
            if (metricsEnabled)
            {
                var drop = Assert.Single(drops);
                Assert.Equal("entry", drop.Tags["mesh_name"]);
                Assert.Equal("actor", drop.Tags["surface"]);
                Assert.Equal("send", drop.Tags["message_kind"]);
                Assert.Equal("stale_target", drop.Tags["reason"]);
            }
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MissingActorSend_FollowOrPrewarmKeepsTheMessage(bool prewarm)
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, observer);
        long dropped = 0;
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.mesh_node.messages.dropped"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, count, _, _) => Interlocked.Add(ref dropped, count)
        );
        listener.Start();
        try
        {
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            Assert.Null(state.Actor);
            var target = actorRef;
            var inboundActor = prewarm
                ? actorRef
                : actorRef with
                {
                    NodeRid = RoutingId.From("old-owner"),
                };
            if (prewarm)
                await runtime.RegisterActorJoinPrewarmAsync(
                    "kept-prewarm",
                    actorRef.ActorId,
                    actorRef.Generation,
                    TimeProvider.System.GetElapsedTime(0, TimeProvider.System.GetTimestamp())
                        + TimeSpan.FromSeconds(30),
                    default
                );
            else
            {
                state.Handoff.BeginCapture();
                Assert.Empty(
                    state.Handoff.CutoverCaptureToMessageFollow(
                        0,
                        inboundActor,
                        target,
                        "entry",
                        31,
                        32,
                        41,
                        42,
                        51,
                        52,
                        TimeSpan.FromSeconds(5)
                    )
                );
            }
            var sourceNodeRid = prewarm ? RoutingId.From("kept-source") : node.RoutingId;
            var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                inboundActor,
                inboundActor,
                sourceNodeRid,
                RoutingId.From("kept-session"),
                0,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                prewarm
                    ? new ZLinkBackendActorRouteContext(default, 0, 0, 0, 0)
                    : new ZLinkBackendActorRouteContext(new MeshOperationId(11, 13), 0, 31, 41, 51),
                CreateHeader("kept-send"),
                Message.From("kept-body"),
                requestSource: AcceptedRequestSource(sourceNodeRid)
            );
            await new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            ).DispatchAsync(new ZLinkSpotActorFrameBatch([frame]), default);
            if (prewarm)
            {
                Assert.True(
                    state.Handoff.Import(
                        PrewarmJoinRequest("kept-prewarm", actorRef.ActorId, actorRef.Generation),
                        out _
                    )
                );
                runtime.CompleteActorJoinPrewarmMigration("kept-prewarm", state);
                var replay = state.Handoff.PrepareImportedReplay([]);
                Assert.Equal("kept-body", Encoding.UTF8.GetString(Assert.Single(replay).Body));
            }
            else
            {
                await node.FinalPartAttempted.Task.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal(target, node.LastMessageFollowActor);
                Assert.Equal(
                    Encoding.UTF8.GetBytes("kept-body"),
                    node.MessageFollowParts[1].Payload
                );
                state.Handoff.CompleteSourceMigration();
            }
            Assert.Empty(
                observer.Events.Where(flow =>
                    flow.PacketName == "kept-send" && flow.Outcome == "failed"
                )
            );
            Assert.Equal(0, Interlocked.Read(ref dropped));
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    [Theory]
    [InlineData("normal", false, false)]
    [InlineData("cancel", false, false)]
    [InlineData("deadline", false, false)]
    [InlineData("shutdown", false, false)]
    [InlineData("normal", true, false)]
    [InlineData("cancel", true, false)]
    [InlineData("deadline", true, false)]
    [InlineData("shutdown", true, false)]
    [InlineData("normal", false, true)]
    [InlineData("cancel", false, true)]
    [InlineData("deadline", false, true)]
    [InlineData("shutdown", false, true)]
    [InlineData("normal", true, true)]
    [InlineData("cancel", true, true)]
    [InlineData("deadline", true, true)]
    [InlineData("shutdown", true, true)]
    [InlineData("lifecycle", false, false)]
    [InlineData("lifecycle", true, false)]
    [InlineData("lifecycle", false, true)]
    [InlineData("lifecycle", true, true)]
    public async Task Actor_PublicTypedReply_ConvertsAfterOriginalTerminal(
        string terminal,
        bool throwing,
        bool nativeEnvelope
    )
    {
        CountingActorReplyConverter.Reads = 0;
        CountingActorReplyConverter.Throw = throwing;
        using var context = Systems.Zlink.Zlink.CreateContext();
        var clock = new ActorReceiverClock();
        await using var mesh = new ZLinkManagedMeshNode(
            context,
            "entry",
            deadlineTimeProvider: clock
        );
        mesh.SetRoutingId(RoutingId.From("entry-node"));
        var physicalActor = mesh.CreateActor("actor-a");
        await using var receiver = new ZLinkBackendSpotNodeWrapper(mesh);
        var node = new CapturingSpotNode { ActorRequestNode = receiver };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, _) = await CreateStartedRuntimeAsync(node, observer);
        using var cancellation = new CancellationTokenSource();
        try
        {
            var caller = Request();
            var (record, requestParts) = await ReceiveActorRequest();
            Assert.Equal(1, mesh.PendingOperationCount);
            var pending = Assert.IsType<ZLinkManagedMeshNode.PendingOperation<CountingActorReply>>(
                mesh._operations[record.OperationId.Low]
            );
            // Cooperative native input uses the SAME receiver captured before local
            // submission; no replacement decoder or pending operation is installed.
            var replyRoute = Assert.IsType<ZLinkManagedMeshNode.LocalActorReplyRoute>(
                record.CaptureReplyRoute()!.Target
            );
            var physical = Assert.IsAssignableFrom<
                Action<ZLinkManagedMeshNode.ManagedRequestCompletion>
            >(replyRoute.PhysicalCompletion);
            Assert.Equal(0, CountingActorReplyConverter.Reads);
            var requestHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                requestParts[0].AsReadOnlyMemory()
            );
            ZLinkMessageParts.DisposeAll(requestParts);
            Exception? originalFailure = null;
            if (terminal != "normal")
            {
                if (terminal == "cancel")
                    cancellation.Cancel();
                else if (terminal == "deadline")
                {
                    clock.Timestamp += TimeSpan.FromSeconds(5).Ticks;
                    mesh.ExpireOperations();
                }
                else if (terminal == "lifecycle")
                    // Cooperative lifecycle failure enters the existing exact-pair owner.
                    mesh.FailNativeDeadline(
                        pending,
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Actor request lifecycle ended."
                        )
                    );
                else
                    mesh.CloseSubmissions();
                originalFailure = await Record.ExceptionAsync(() =>
                    caller.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.NotNull(originalFailure);
                if (terminal == "cancel")
                    Assert.Equal(
                        cancellation.Token,
                        Assert
                            .IsAssignableFrom<OperationCanceledException>(originalFailure)
                            .CancellationToken
                    );
                else
                    Assert.Equal(
                        terminal == "deadline" ? ZLinkFrameworkErrorKind.DeadlineExceeded
                            : terminal == "lifecycle" ? ZLinkFrameworkErrorKind.Unavailable
                            : ZLinkFrameworkErrorKind.ShuttingDown,
                        Assert.IsType<ZLinkFrameworkException>(originalFailure).Kind
                    );
                Assert.Equal(0, mesh.PendingOperationCount);
                await mesh.Completions.CompletionDrained.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Null(pending.Decode);
            }
            var replyHeader = requestHeader with
            {
                Kind = ZlinkStreamMessageKind.Response,
                Name = string.Empty,
            };
            using var response = Message.From(
                ZLinkStreamFrameCodec.Encode(
                    ZLinkStreamProtocolDefaults.EncodeHeader(replyHeader).Span,
                    "{\"Value\":\"reply\"}"u8.ToArray()
                )
            );
            if (nativeEnvelope)
            {
                using var payload =
                    ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage([response]);
                Message[] wire =
                [
                    ZLinkRecordCodec.Encode(
                        ZLinkRecordKind.Service,
                        ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                            record.OperationId.Low,
                            RequestResult.Ok,
                            0,
                            payload.Size
                        ),
                        payload.AsReadOnlySpan()
                    ),
                ];
                mesh.CompleteNativeApplicationRequest(pending, RequestResult.Ok, wire, physical);
                Assert.All(wire, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
            }
            else
                Assert.Equal(SubmitResult.Ok, record.Reply([response]));
            if (terminal == "normal")
            {
                if (throwing)
                {
                    var error = Assert.IsType<ZLinkFrameworkException>(
                        await Record.ExceptionAsync(() => caller.WaitAsync(TimeSpan.FromSeconds(5)))
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, error.Kind);
                    Assert.IsType<JsonException>(error.InnerException);
                }
                else
                    Assert.Equal("reply", (await caller.WaitAsync(TimeSpan.FromSeconds(5))).Value);
            }
            // The retained SubmitActor callback runs synchronously on this idle lane.
            Assert.Equal(1, CountingActorReplyConverter.Reads);
            Assert.Equal(0, mesh.PendingOperationCount);
            if (originalFailure is not null)
                Assert.Same(originalFailure, await Record.ExceptionAsync(() => caller));
            var terminals = observer
                .Events.Where(e =>
                    e.ActorId == physicalActor.ActorId && e.Phase is "reply_received" or "failed"
                )
                .ToArray();
            Assert.Single(terminals);

            async Task<CountingActorReply> Request() =>
                await new ZLinkActorClient(runtime)
                    .RequestToActor("actor-a", new ProbeRouteMessage("request"))
                    .Timeout(TimeSpan.FromSeconds(1))
                    .Async<CountingActorReply>(cancellation.Token);

            async Task<(MeshReceiveRecord, IReadOnlyList<Message>)> ReceiveActorRequest()
            {
                var end = System.Diagnostics.Stopwatch.StartNew();
                while (end.Elapsed < TimeSpan.FromSeconds(5))
                {
                    using var ready = new MeshReadyBatch();
                    mesh.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
                    for (var i = 0; i < ready.Count; i++)
                    {
                        using var claim = ready.TakeClaim(i);
                        using var batch = new MeshReceiveBatch();
                        while (claim.Receive(batch, RecvFlags.DontWait))
                        {
                            for (var j = 0; j < batch.Count; j++)
                                if (batch[j].OperationKind == MeshOperationKind.ActorRequest)
                                    return (batch[j], batch.RetainMessage(j));
                            batch.Reset();
                        }
                    }
                    await Task.Delay(5);
                }
                throw new TimeoutException("Real Actor request was not queued.");
            }
        }
        finally
        {
            mesh.CloseSubmissions();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [JsonConverter(typeof(CountingActorReplyConverter))]
    private sealed record CountingActorReply(string Value);

    private sealed class CountingActorReplyConverter : JsonConverter<CountingActorReply>
    {
        internal static int Reads;
        internal static bool Throw;

        public override CountingActorReply Read(
            ref Utf8JsonReader reader,
            Type type,
            JsonSerializerOptions options
        )
        {
            Interlocked.Increment(ref Reads);
            using var document = JsonDocument.ParseValue(ref reader);
            if (Throw)
                throw new JsonException("Actor reply conversion failed.");
            return new CountingActorReply(document.RootElement.GetProperty("Value").GetString()!);
        }

        public override void Write(
            Utf8JsonWriter writer,
            CountingActorReply value,
            JsonSerializerOptions options
        ) => throw new NotSupportedException();
    }

    private sealed class ActorReceiverClock : TimeProvider
    {
        internal long Timestamp;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Timestamp;
    }

    [Theory]
    [InlineData(false, "normal")]
    [InlineData(true, "normal")]
    [InlineData(false, "source")]
    [InlineData(true, "source")]
    [InlineData(false, "target")]
    [InlineData(true, "target")]
    public async Task Owned_disconnect_finishes_callback_and_the_next_actor_record(
        bool joined,
        string queue
    )
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(OwnedDisconnectEntrySpot),
            userSpotType: typeof(OwnedDisconnectSpot)
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            if (joined)
            {
                var created = await runtime.GetOrCreateAsync<OwnedDisconnectSpot>(
                    "owned-disconnect-spot"
                );
                Assert.True(
                    (
                        await GetSpotActivation(runtime, created.Spot.SpotId)
                            .JoinActorAsync(actor, ZLinkMessage.Empty, default)
                    ).Accepted
                );
            }
            state.BindSession(
                RoutingId.From("session-owner"),
                RoutingId.From("session"),
                "binding",
                objectGeneration: actorRef.Generation,
                authorityOwnerGeneration: 1,
                meshName: ZLinkMeshName.FromBoundary("entry", "mesh"),
                ownerLeaseGeneration: 1,
                bindingGeneration: 7,
                sessionOwnerNodeGeneration: 2
            );
            var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                actorRef,
                actorRef,
                RoutingId.From("message-follow-hop"),
                RoutingId.From("hop-session"),
                7,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(3, 7),
                    1,
                    1,
                    1,
                    1,
                    ReplyRequestId: 7
                )
                {
                    IsDisconnectNotification = true,
                },
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new ZlinkStreamRequestSeq(7),
                    ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                    ZlinkStreamMetadata.Empty
                ),
                Message.From(
                    ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                        RoutingId.From("session-owner"),
                        2,
                        7
                    )
                ),
                requestSource: null
            );
            if (queue == "source")
            {
                var source = new ZLinkActorHandoffState(actorRef.ActorId, TimeProvider.System);
                source.BeginCapture();
                var local = AcceptedRequestSource(actorRef.NodeRid);
                Assert.Equal(
                    ZLinkActorHandoffCaptureResult.Captured,
                    source.TryCapture(
                        frame,
                        local,
                        static (owner, pending) =>
                        {
                            pending.BindDisconnectRelay(owner);
                            ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(pending);
                        }
                    )
                );
                var captured = Assert.Single(source.SnapshotFrames());
                var frozen = ZLinkCanonicalActorAcceptedJournal.Encode(
                    new(captured, local, actorRef),
                    actorRef
                );
                var decoded = ZLinkCanonicalActorAcceptedJournal.Decode(
                    frozen,
                    captured.ArrivalIndex
                );
                Assert.Equal(local, decoded.Source);
                _ = source.AbortCapture();
                frame = ZLinkActorHandoffFrames.Restore(actorRef, [decoded.Frame])[0];
            }
            if (queue == "target")
            {
                var target = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
                Assert.True(target.Import(ActorHandoffTests.CommitRequest("handoff-1", []), out _));
                _ = target.PrepareImportedReplay([]);
                Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, target.TryCapture(frame));
                var journal = target.SnapshotFinalReplay();
                Assert.Single(journal);
                target.AcknowledgeReplayedFrame();
                Assert.True(target.TryCompleteTransferredActorReplay("handoff-1"));
                frame = ZLinkActorHandoffFrames.Restore(actorRef, journal)[0];
                Assert.Null(frame.RequestSource);
                Assert.True(frame.RouteContext.IsDisconnectNotification);
            }
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            var replies = new List<ZLinkActorReply?>();
            var terminals = state.AdmitDurablePrefix([
                new ZLinkActorDurableRecord(async ct =>
                {
                    using var dispatch = state.EnterDispatch();
                    await pipeline.DispatchOwnedFrameAsync(
                        new([frame]),
                        (_, reply, _) =>
                        {
                            replies.Add(reply);
                            return ValueTask.CompletedTask;
                        },
                        deadline.Token
                    );
                }),
                new ZLinkActorDurableRecord(async ct =>
                {
                    using var dispatch = state.EnterDispatch();
                    await pipeline.DispatchOwnedFrameAsync(
                        ZLinkActorHandoffIngress.CaptureMovingFrames(
                            ZLinkApplicationJobOrigin.Remote,
                            runtime,
                            "entry",
                            CreateActorRequestParts(actorRef, "after-disconnect", "next", 0, 0)
                        ),
                        (_, reply, _) =>
                        {
                            replies.Add(reply);
                            return ValueTask.CompletedTask;
                        },
                        deadline.Token
                    );
                }),
            ]);
            await Task.WhenAll(terminals).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, actor.OwnedDisconnectCalls);
            Assert.False(state.TryGetBoundSession(out _));
            Assert.Equal(2, replies.Count);
            Assert.All(
                replies,
                reply => Assert.Equal(ZlinkStreamMessageKind.Response, reply?.Kind)
            );
        }
        finally
        {
            deadline.Cancel();
            await runtime.StopAsync(default);
        }
    }

    private sealed class OwnedDisconnectEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<OwnedDisconnectNextHandler, ProbeActor>(
                "after-disconnect"
            );

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            actor.OwnedDisconnectCalls++;
            if (actor.DisconnectFailure is { } failure)
                return ValueTask.FromException(failure);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OwnedDisconnectNextHandler
        : IZLinkEntrySpotActorRequestHandler<
            OwnedDisconnectEntrySpot,
            ProbeActor,
            string,
            ProbeReply
        >
    {
        public ValueTask<ProbeReply> HandleAsync(
            OwnedDisconnectEntrySpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal(1, actor.OwnedDisconnectCalls);
            return ValueTask.FromResult(new ProbeReply(request));
        }
    }

    private sealed class OwnedDisconnectSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<OwnedDisconnectSpotNextHandler, ProbeActor>(
                "after-disconnect"
            );

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal(Context.SpotId, ZLinkSpotAmbientContext.CurrentOrDefault?.SpotId);
            actor.OwnedDisconnectCalls++;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OwnedDisconnectSpotNextHandler
        : IZLinkSpotActorRequestHandler<OwnedDisconnectSpot, ProbeActor, string, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            OwnedDisconnectSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal(1, actor.OwnedDisconnectCalls);
            return ValueTask.FromResult(new ProbeReply(request));
        }
    }

    [Theory]
    [InlineData("same", 1, false)]
    [InlineData("other-rid", 0, false)]
    [InlineData("other-owner-generation", 0, false)]
    [InlineData("other-binding-generation", 0, false)]
    [InlineData("absent", 1, false)]
    [InlineData("malformed", 0, false)]
    [InlineData("same", 1, true)]
    [InlineData("other-rid", 0, true)]
    [InlineData("other-owner-generation", 0, true)]
    [InlineData("other-binding-generation", 0, true)]
    [InlineData("absent", 1, true)]
    [InlineData("malformed", 0, true)]
    [InlineData("refused", 1, true)]
    public async Task Disconnect_pipeline_uses_body_identity_after_message_follow(
        string scenario,
        int callbacks,
        bool request
    )
    {
        var logs = new DisconnectLogProvider();
        using var captureFactory = LoggerFactory.Create(builder => builder.AddProvider(logs));
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(OwnedDisconnectEntrySpot),
            loggerFactory: captureFactory
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            if (scenario == "refused")
                actor.DisconnectFailure = new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "The room refused the disconnect."
                );
            if (scenario != "absent")
                state.BindSession(
                    RoutingId.From(scenario == "other-rid" ? "node-b" : "node-a"),
                    RoutingId.From("session"),
                    "current-token",
                    objectGeneration: actorRef.Generation,
                    authorityOwnerGeneration: 1,
                    meshName: ZLinkMeshName.FromBoundary("entry", "meshName"),
                    ownerLeaseGeneration: 1,
                    bindingGeneration: scenario == "other-binding-generation" ? 8UL : 7UL,
                    sessionOwnerNodeGeneration: scenario == "other-owner-generation" ? 3UL : 2UL
                );
            var endpoint = new DisconnectEndpoint(actor);
            var replies = new List<byte[]>();
            var frame = new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                actorRef,
                actorRef,
                RoutingId.From("message-follow-hop"),
                RoutingId.From("hop-session"),
                request ? 7UL : 0UL,
                request ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind : 0,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(3, 7),
                    1,
                    1,
                    1,
                    1,
                    ReplyRequestId: request ? 7UL : 0UL,
                    ReplyFlags: request ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind : 0,
                    IsBoundSessionRoute: true,
                    BoundSession: new Pb.BoundSessionTail
                    {
                        SourceBindingGeneration = 7,
                        SourceSessionSequence = 1,
                    }
                )
                {
                    IsDisconnectNotification = request && scenario != "malformed",
                },
                request
                    ? new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Request,
                        ZlinkStreamCodec.Raw,
                        ZlinkStreamHeaderFlags.HasRequestSeq,
                        new ZlinkStreamRequestSeq(7),
                        ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                        ZlinkStreamMetadata.Empty
                    )
                    : CreateHeader(ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName),
                Message.From(
                    scenario == "malformed"
                        ? []
                        : ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                            RoutingId.From("node-a"),
                            2,
                            7
                        )
                ),
                requestSource: request && scenario != "malformed"
                    ? null
                    : AcceptedRequestSource(RoutingId.From("message-follow-hop")),
                directReply: parts =>
                {
                    replies.Add(parts.Single().AsReadOnlySpan().ToArray());
                    return SubmitResult.Ok;
                }
            );
            await new ZLinkActorInboundPipeline(runtime, endpoint, "entry").DispatchAsync(
                new ZLinkSpotActorFrameBatch([frame]),
                CancellationToken.None
            );
            Assert.Equal(callbacks, actor.OwnedDisconnectCalls);
            if (request)
            {
                Assert.Collection(
                    replies,
                    reply =>
                    {
                        Assert.True(
                            ZLinkStreamFrameCodec.TryDecode(reply, out var header, out var body)
                        );
                        if (scenario == "refused")
                        {
                            var error = DecodeReplyFrame<ZLinkStreamWireError>(reply);
                            Assert.Equal(ZlinkStreamMessageKind.Error, error.Header.Kind);
                            Assert.Equal("rejected", error.Payload.Code);
                            return;
                        }
                        Assert.Equal(
                            ZlinkStreamMessageKind.Response,
                            ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Kind
                        );
                        Assert.Empty(body.ToArray());
                    }
                );
            }
            else
                Assert.Empty(replies);
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
            if (scenario == "malformed")
                Assert.Contains(
                    logs.Events,
                    item =>
                        item.Level == LogLevel.Warning
                        && item.Text.Contains("ProtocolError", StringComparison.Ordinal)
                );
            else
                Assert.DoesNotContain(
                    logs.Events,
                    item => item.Text.Contains("ProtocolError", StringComparison.Ordinal)
                );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class DisconnectEndpoint(IZLinkActor actor) : IZLinkActorInboundEndpoint
    {
        public IZLinkActor? ResolveActor(ZLinkActorRuntimeState state) => actor;

        public ValueTask DispatchAsync(
            IZLinkActor actor,
            ZLinkActorRuntimeState state,
            ZlinkStreamHeader header,
            Message body,
            RoutingId sourceSessionRid,
            bool relocationReplay,
            CancellationToken cancellationToken,
            bool callerOwnsDispatchTurn = false
        ) => throw new InvalidOperationException();

        public ValueTask<ZLinkActorReply?> DispatchForReplyAsync(
            IZLinkActor actor,
            ZLinkActorRuntimeState state,
            ZlinkStreamHeader header,
            Message body,
            RoutingId sourceSessionRid,
            bool relocationReplay,
            CancellationToken cancellationToken,
            bool callerOwnsDispatchTurn = false,
            Action<ZLinkActorReply>? registerReply = null,
            TimeSpan? requestDeadline = null
        ) => throw new InvalidOperationException();
    }

    private sealed class DisconnectLogProvider : ILoggerProvider, ILogger
    {
        public ConcurrentQueue<(LogLevel Level, string Text)> Events { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public bool IsEnabled(LogLevel level) => true;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public void Log<TState>(
            LogLevel level,
            EventId id,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => Events.Enqueue((level, formatter(state, exception)));

        public void Dispose() { }
    }

    [Fact]
    public void Missing_actor_factory_is_not_found_and_is_not_retryable()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.ActorCatalog.Build([]);

        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            registration.ActorCatalog.ResolveFactory("unregistered")
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.DoNotRetry, error.RetryAdvice);
    }

    [Theory]
    [InlineData(null)]
    [InlineData((byte)17)]
    public async Task BoundSessionAsyncSend_UsesCommittedRelocationRouteBeforeAck(
        byte? unreliableChannel
    )
    {
        var localNode = new CapturingSpotNode();
        localNode.SetRoutingId(RoutingId.From("target-node"));
        var state = new ZLinkActorRuntimeState("actor-1");
        var sessionNode = RoutingId.From("session-node");
        var sessionRid = RoutingId.From("session-rid");
        state.StageRelocationSessionRoute(
            "handoff-1",
            new ZLinkRemoteActorBoundSessionRoute(
                sessionNode,
                sessionRid,
                "binding-1",
                BindingGeneration: 4,
                ObjectGeneration: 7,
                AuthorityOwnerGeneration: 11,
                MeshName: "play",
                TargetNodeGeneration: 4,
                OwnerLeaseGeneration: 8,
                SessionOwnerNodeGeneration: 3,
                AcceptedHighWater: 9
            )
        );
        state.MarkRelocationSessionAuthorityCommitted(
            "handoff-1",
            new ZLinkBackendActorRef(RoutingId.From("target-node"), "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

        var relays = 0;
        ZLinkActorBoundSession? selected = null;
        var coordinator = new ZLinkActorBoundSessionCoordinator(
            actorId =>
            {
                Assert.Equal("actor-1", actorId);
                return state;
            },
            () => localNode,
            _ => localNode,
            new ZLinkFrameworkRegistration(),
            () => CancellationToken.None
        )
        {
            RemoteBoundSessionPushAsync = (_, session, frame, channel, _) =>
            {
                Assert.Equal("join-notify", System.Text.Encoding.UTF8.GetString(frame));
                Assert.Equal(unreliableChannel, channel);
                relays++;
                selected = session;
                return ValueTask.FromResult(
                    new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted)
                );
            },
        };

        using var frame = Message.From("join-notify");
        var result = await coordinator.SendIfBoundToAsync(
            "actor-1",
            "binding-1",
            [frame],
            CancellationToken.None,
            unreliableChannel
        );

        Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, result.Status);
        Assert.Equal(1, relays);
        var route = Assert.IsType<ZLinkActorBoundSession>(selected);
        Assert.Equal(sessionNode, route.SessionNodeRid);
        Assert.Equal(sessionRid, route.SessionRid);
        Assert.Equal((ulong)12, route.AuthorityOwnerGeneration);
        Assert.Equal((ulong)5, route.TargetNodeGeneration);
        Assert.Equal((ulong)9, route.OwnerLeaseGeneration);
    }

    [Fact]
    public async Task NativeBoundSession_UnreliableSendWithoutLocalSession_IsRejected()
    {
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("native-bound-send-node"));
        var state = new ZLinkActorRuntimeState("native-bound-send-actor");
        var bindingToken = ZLinkActorBoundSessionBindingToken.Native(
            RoutingId.From("native-bound-send-session")
        );
        state.BindSession(
            node.RoutingId,
            RoutingId.From("native-bound-send-session"),
            bindingToken,
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: ZLinkMeshName.FromBoundary("test", "mesh"),
            ownerLeaseGeneration: 1
        );
        state.BindNativeActorRef(new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1));
        var coordinator = new ZLinkActorBoundSessionCoordinator(
            _ => state,
            () => node,
            _ => node,
            new ZLinkFrameworkRegistration(),
            () => CancellationToken.None
        );
        using var frame = Message.From("unreliable-payload");

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await coordinator.SendIfBoundToAsync(
                state.ActorId,
                bindingToken,
                [frame],
                CancellationToken.None,
                unreliableChannel: 3
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
        Assert.Equal(
            "A native Actor bound-session send does not support unreliable delivery.",
            failure.Message
        );
        Assert.Equal(0, node.BoundSessionSendAttempts);
    }

    [Fact]
    public void SpotActivationTypes_ExposeOnlyTheirLifecycleContext()
    {
        Assert.True(typeof(ZLinkSpotActivation).IsAbstract);
        Assert.True(typeof(IZLinkSpotContext).IsAssignableFrom(typeof(ZLinkUserSpotActivation)));
        Assert.False(
            typeof(IZLinkInstanceSpotContext).IsAssignableFrom(typeof(ZLinkUserSpotActivation))
        );
        Assert.True(
            typeof(IZLinkInstanceSpotContext).IsAssignableFrom(typeof(ZLinkInstanceSpotActivation))
        );
        Assert.False(
            typeof(IZLinkSpotContext).IsAssignableFrom(typeof(ZLinkInstanceSpotActivation))
        );
        Assert.True(
            typeof(IZLinkSpotHandlerRegistrySink).IsAssignableFrom(typeof(ZLinkUserSpotActivation))
        );
        Assert.False(
            typeof(IZLinkSpotHandlerRegistrySink).IsAssignableFrom(
                typeof(ZLinkInstanceSpotActivation)
            )
        );

        Assert.Contains(
            typeof(ZLinkUserSpotActivation).GetMethods(),
            static method => method.Name == nameof(IZLinkSpotContext.RelocationReady)
        );
        Assert.DoesNotContain(
            typeof(ZLinkInstanceSpotActivation).GetMethods(),
            static method => method.Name == nameof(IZLinkSpotContext.RelocationReady)
        );
    }

    [Fact]
    public void SpotContextClose_ReturnsCompletionResult()
    {
        Assert.Equal(
            typeof(ValueTask<bool>),
            typeof(IZLinkSpotContext).GetMethod("CloseAsync")?.ReturnType
        );
        Assert.Equal(
            typeof(ValueTask<bool>),
            typeof(IZLinkInstanceSpotContext).GetMethod("CloseAsync")?.ReturnType
        );
    }

    [Fact]
    public async Task EntrySpot_Identity_Is_FrameworkIssued_After_Node_Bind()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode();
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["entry"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "entry",
            RoutingId = RoutingId.From("entry-node"),
            Router = new ZLinkSpotRouterCapabilityRegistration { BindEndpoint = "inproc://entry" },
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );

        await runtime.StartAsync(CancellationToken.None);
        try
        {
            Assert.Null(registration.SpotNodes["entry"].EntrySpotType);
            Assert.StartsWith(
                "entry-entry-",
                node.EntryRoutingId.ToString(),
                StringComparison.Ordinal
            );
            // RouteMesh 10.0.0 MeshNode startup ordering (spec 21-mesh-node §3):
            // routing id and object role, then ROUTER bind (+ channels + Start),
            // then entry-spot configuration. The 9.x order applied the entry-spot
            // routing id before the router bind; the node now binds/starts before
            // any entry-spot use.
            Assert.Equal(
                new[]
                {
                    "node-rid:entry-node",
                    "object-role:None",
                    "router-bind:inproc://entry",
                    "node-route-handler",
                    "node-start",
                    "entry-facade",
                },
                node.InitializationEvents.Take(6)
            );
            Assert.StartsWith(
                "entry-rid:entry-entry-",
                node.InitializationEvents.ElementAt(6),
                StringComparison.Ordinal
            );
            Assert.Equal("ingress-activate", node.InitializationEvents.ElementAt(7));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Startup_prepares_immediate_Node_Channel_Actor_and_UserSpot_ingress()
    {
        var node = new CapturingSpotNode();
        Task<ActorCreateOperationTerminal>? actorIngress = null;
        Task<UserSpotOperationTerminal>? userSpotIngress = null;
        var nodeReply = new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var channelReply = new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        node.NativeIngressOnStart = () =>
        {
            var targetRid = RoutingId.From("entry-node");
            actorIngress = node.ActorCreateOperationTarget!.CreateAsync(
                    new ActorCreateOperation(
                        1,
                        new MeshOperationId(1, 1),
                        RoutingId.From("startup-source"),
                        1,
                        "startup-actor",
                        "startup-actor-type",
                        ulong.MaxValue,
                        targetRid,
                        1,
                        ZLinkEnvelopeCodec.DefaultContentType,
                        ReadOnlyMemory<byte>.Empty
                    ),
                    CancellationToken.None
                )
                .AsTask();
            userSpotIngress = node.UserSpotOperationTarget!.CreateAsync(
                    new UserSpotCreateOperation(
                        2,
                        new MeshOperationId(1, 2),
                        RoutingId.From("startup-source"),
                        1,
                        "startup-spot",
                        typeof(EmptyUserSpot).FullName!,
                        ulong.MaxValue,
                        targetRid,
                        1,
                        ZLinkEnvelopeCodec.DefaultContentType,
                        ReadOnlyMemory<byte>.Empty
                    ),
                    CancellationToken.None
                )
                .AsTask();
        };
        node.ApplicationIngressOnActivation = () =>
        {
            node.NodeRouteHandler!([
                CreateImmediateMeshRequest(
                    value: "node",
                    channelName: null,
                    requestSequence: 11,
                    nodeReply
                ),
            ]);
            node.NodeRouteHandler!([
                CreateImmediateMeshRequest(
                    value: "channel",
                    channelName: "startup-channel",
                    requestSequence: 12,
                    channelReply
                ),
            ]);
        };

        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(EmptyUserSpot),
            includeImmediateIngressHandlers: true
        );
        try
        {
            Assert.True(node.ActorTargetReadyAtStart);
            Assert.True(node.UserSpotTargetReadyAtStart);
            Assert.True(node.NodeRouteReadyAtStart);
            Assert.True(node.EntryDispatchReadyAtActivation);

            var events = node.InitializationEvents.ToArray();
            var start = Array.IndexOf(events, "node-start");
            var activate = Array.IndexOf(events, "ingress-activate");
            Assert.InRange(Array.IndexOf(events, "actor-create-target"), 0, start - 1);
            Assert.InRange(Array.IndexOf(events, "user-spot-target"), 0, start - 1);
            Assert.InRange(Array.IndexOf(events, "node-route-handler"), 0, start - 1);
            Assert.True(activate > start);

            var actorError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actorIngress!
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, actorError.Kind);
            var spotError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await userSpotIngress!
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, spotError.Kind);
            Assert.Equal("NODE", await nodeReply.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal("CHANNEL", await channelReply.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Automatic_Route_Target_Convergence_Is_Unavailable_Not_NotFound()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            topology: new TestRouteMeshTopology(
                ZLinkRouteMeshTargetClassification.Unknown,
                CompleteSnapshot: null
            ),
            includeActorFactory: false
        );
        try
        {
            var error = Assert.Throws<ZLinkFrameworkException>(() =>
                runtime.EnsureKnownRouteMeshPeer(
                    "entry",
                    RoutingId.From("remote-node"),
                    "SPOT",
                    "remote"
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, error.RetryAdvice);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Automatic_Route_Target_Absent_From_Complete_Snapshot_Is_NotFound()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            topology: new TestRouteMeshTopology(
                ZLinkRouteMeshTargetClassification.Unknown,
                CompleteSnapshot: Array.Empty<ZLinkRouteMeshPeerIdentity>()
            ),
            includeActorFactory: false
        );
        try
        {
            var error = Assert.Throws<ZLinkFrameworkException>(() =>
                runtime.EnsureKnownRouteMeshPeer(
                    "entry",
                    RoutingId.From("remote-node"),
                    "SPOT",
                    "remote"
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            Assert.Equal(ZLinkRetryAdvice.DoNotRetry, error.RetryAdvice);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Automatic_Route_Target_Uses_Handshake_Admitted_Peer_Missing_From_Snapshot()
    {
        var node = new CapturingSpotNode();
        var targetRid = RoutingId.From("handshake-admitted-node");
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Manual,
                MeshPeerState.Admitted,
                targetRid,
                1,
                1,
                "tcp://127.0.0.1:7101",
                0,
                0,
                1
            )
        );
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            topology: new TestRouteMeshTopology(
                ZLinkRouteMeshTargetClassification.Unknown,
                CompleteSnapshot: Array.Empty<ZLinkRouteMeshPeerIdentity>()
            ),
            includeActorFactory: false
        );
        try
        {
            runtime.EnsureKnownRouteMeshPeer("entry", targetRid, "packet", "GetNodeStatus");
            Assert.Equal(0, node.MeshPeerSnapshotReads);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SpotNode_Initializer_Applies_Router_HighWaterMark_Without_SendTimeout()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode();
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["publisher"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "publisher",
            RoutingId = RoutingId.From("publisher-node"),
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = "inproc://publisher",
                SocketConfig = { SendHighWaterMark = 17 },
            },
            ChannelMemberships = { new ZLinkMeshChannelMembership { ChannelName = "events" } },
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );

        await runtime.StartAsync(CancellationToken.None);
        try
        {
            Assert.Equal(17UL, node.RouterHighWaterMark);
            Assert.DoesNotContain(
                typeof(IZLinkBackendSpotNode).GetMethods(),
                method => method.Name == "SetRouterSendTimeout"
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RouteClient_NodeSubmitAsync_Forwards_The_Metadata_Snapshot()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var client = new ZLinkRouteClient(runtime);

            await client
                .SendToNode("entry", RoutingId.From("target-node"), new ProbeRouteMessage("send"))
                .Metadata("trace-id", "first")
                .Metadata("trace-id", "last")
                .Async();

            Assert.Equal(RoutingId.From("target-node"), node.LastNodeSendTarget);
            Assert.Equal(SendFlags.None, node.LastNodeSendFlags);
            Assert.NotNull(node.LastNodeSendMetadata);
            var metadata = ZLinkMeshMetadataCodec.ProjectWireMetadata(node.LastNodeSendMetadata);
            Assert.Equal("last", metadata.Find("trace-id"));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RouteClient_NodeRequest_Forwards_The_Metadata_Snapshot()
    {
        var node = new CapturingSpotNode
        {
            NodeRequestFailure = new InvalidOperationException("request captured"),
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var client = new ZLinkRouteClient(runtime);

            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                client
                    .RequestToNode(
                        "entry",
                        RoutingId.From("target-node"),
                        new ProbeRouteMessage("request")
                    )
                    .Metadata("trace-id", "request")
                    .Async<ProbeReply>()
                    .AsTask()
            );

            Assert.Equal("request captured", failure.Message);
            Assert.Equal(RoutingId.From("target-node"), node.LastNodeRequestTarget);
            Assert.Equal(SendFlags.None, node.LastNodeRequestFlags);
            Assert.NotNull(node.LastNodeRequestMetadata);
            var metadata = ZLinkMeshMetadataCodec.ProjectWireMetadata(node.LastNodeRequestMetadata);
            Assert.Equal("request", metadata.Find("trace-id"));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Creation_Uses_The_FrameworkIssued_EntrySpot_Identity()
    {
        var services = new ServiceCollection()
            .AddScoped<CreationProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        var registration = new ZLinkFrameworkRegistration
        {
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.SpotNodes["entry"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "entry",
            RoutingId = RoutingId.From("entry-node"),
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = "inproc://entry-actor",
            },
            EntrySpotType = typeof(ProbeEntrySpot),
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(CreationProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(CreationProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var created = await runtime.CreateActorAsync("actor-entry-rid", "probe");
            Assert.True(runtime.TryGetCreatedActorState("actor-entry-rid", out var state));
            var context = created.Actor.Context;
            var backendActor = Assert.Single(node.CreatedActors);

            Assert.Equal("actor-entry-rid", context.ActorId);
            Assert.Equal(backendActor.Generation, context.ObjectGeneration);
            Assert.Equal("entry", context.MeshName);
            Assert.Same(context, created.Actor.Context);
            Assert.Equal(node.EntryRoutingId, Assert.Single(node.CreatedActorEntryRids));

            var sourceSpotId = context.SpotId;
            state.InvalidateContext();

            // Owner cutover fences operations but leaves source callback
            // identity readable until the source instance is released.
            Assert.Equal("actor-entry-rid", context.ActorId);
            Assert.Equal(backendActor.Generation, context.ObjectGeneration);
            Assert.Equal(sourceSpotId, context.SpotId);
            var stale = Assert.Throws<ZLinkFrameworkException>(() => context.JoinEntrySpot());
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, stale.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CancelledCreateWaiter_DoesNotDetachTheSharedCreationTransaction()
    {
        var probe = new ControlledCreationProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddScoped<ControlledCreationProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["actor-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "actor-node",
            ActorFactories =
            {
                ["controlled"] = new ZLinkActorFactoryRegistration(
                    typeof(ControlledCreationProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(CreationProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime)
        );
        using var cancelledWaiter = new CancellationTokenSource();

        var first = sessions
            .CreateAndBindActorAsync("actor-create-shared", "controlled", cancelledWaiter.Token)
            .AsTask();
        await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancelledWaiter.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);

        var second = sessions
            .CreateAndBindActorAsync("actor-create-shared", "controlled", CancellationToken.None)
            .AsTask();
        Assert.False(second.IsCompleted);
        probe.Release.TrySetResult();

        var result = await second.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("actor-create-shared", result.Actor.Context.ActorId);
        Assert.Single(node.CreatedActors);
        Assert.True(sessions.TryGetCreatedActorState("actor-create-shared", out var state));
        Assert.Same(result.Actor, state.Actor);
    }

    [Fact]
    public async Task ActorActivation_UsesNodeWideConcurrencyAdmission()
    {
        var probe = new ControlledCreationProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddScoped<ControlledCreationProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["actor-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "actor-node",
            ActorFactories =
            {
                ["controlled"] = new ZLinkActorFactoryRegistration(
                    typeof(ControlledCreationProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(CreationProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var admission = new ZLinkActivationConcurrencyAdmission(1);
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime),
            _ => admission
        );

        var first = sessions
            .CreateAndBindActorAsync("actor-concurrency-first", "controlled")
            .AsTask();
        await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var rejected = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sessions.CreateAndBindActorAsync("actor-concurrency-second", "controlled")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, rejected.Kind);
        Assert.Equal(1, admission.Active);

        probe.Release.TrySetResult();
        var firstResult = await first.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("actor-concurrency-first", firstResult.Actor.Context.ActorId);
        Assert.Equal(0, admission.Active);
    }

    [Fact]
    public async Task ActorCreation_PublishFailure_CompensatesClaimNativeActorAndRuntimeState()
    {
        var services = new ServiceCollection()
            .AddScoped<CreationProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        registration.SpotNodes["actor-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "actor-node",
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(CreationProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(CreationProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var lifecycle = new FailingPublishActorLifecycle();
        var teardownEvents = new List<string>();
        node.BeforeDestroy = _ => teardownEvents.Add("native-destroy");
        lifecycle.BeforeRelease = () => teardownEvents.Add("ownership-release");
        var state = new ZLinkActorRuntimeState("actor-create-fail");
        ZLinkActorContext EnsureContext() =>
            state.GetOrCreateContext(() =>
                new ZLinkActorContext(
                    runtime,
                    state,
                    "mesh",
                    state.NativeActorRef?.Generation ?? 1UL,
                    state.SpotId,
                    new ZLinkBoundSessionService(runtime)
                )
            );
        var coordinator = new ZLinkActorCreationCoordinator(
            runtime,
            services,
            () => node,
            lifecycle,
            _ => EnsureContext(),
            (actor, actorState) =>
            {
                actorState.BindActorInstance(actor);
                var context = EnsureContext();
                Assert.Same(context, actor.Context);
                if (actorState.TryBeginActorConfiguration())
                    actor.Configure();
                return context;
            },
            async (actorState, nativeActor, cancellationToken) =>
            {
                await node.DestroyActorAsync(
                    nativeActor,
                    registration.DefaultRequestTimeout,
                    cancellationToken
                );
                await lifecycle.ReleaseActorAsync(actorState.RuntimeActorId, cancellationToken);
                await actorState.ExecuteLockedAsync(
                    () => actorState.ClearAfterDestroyOnLane(),
                    CancellationToken.None
                );
            }
        );

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await coordinator.CreateAndBindActorAsync(
                state,
                state.ActorId,
                "probe",
                ZLinkMessage.Empty,
                failIfExists: true,
                ZLinkActorClaimMode.NewOwner,
                CancellationToken.None
            )
        );

        Assert.Equal("publish failed", failure.Message);
        Assert.Equal(1, lifecycle.ReleaseCalls);
        Assert.Single(node.DestroyedActors);
        Assert.Equal(["native-destroy", "ownership-release"], teardownEvents);
        Assert.Null(state.Actor);
        Assert.Null(state.ActorType);
        Assert.Null(state.NativeActorRef);
    }

    [Fact]
    public async Task ActorDestroy_NativeNotFound_IsTerminalAndThenReleasesOwnership()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var locationRuntime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(locationRuntime, resolvers);
        await CreateTrackedActorOwnershipAsync(
            store,
            locationRuntime.OwnerId,
            lifecycle.ActorOwnership,
            "probe",
            "actor-destroy-not-found",
            RoutingId.From("actor-node"),
            CancellationToken.None
        );

        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode
        {
            DestroyFailure = new ZlinkRequestException(ZlinkRequestException.ErrorCode.NotFound),
        };
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            lifecycle,
            new ZLinkBoundSessionService(runtime)
        );
        var state = sessions.GetOrCreateState("actor-destroy-not-found");
        var context = state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                "mesh",
                state.NativeActorRef?.Generation ?? 1UL,
                state.SpotId,
                new ZLinkBoundSessionService(runtime)
            )
        );
        var actor = new CreationProbeActor(context);
        state.BindActorInstance(actor);
        state.BindNativeActorRef(new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1));

        await sessions.DestroyActorAsync(node.RoutingId, actor);
        await ActorDestroyTerminal.WaitAsync(state);

        Assert.False(sessions.TryGetCreatedActorState(state.ActorId, out _));
        Assert.Single(node.DestroyedActors);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await AuthorityLocationTestFixture.ReadActorAsync(store, state.ActorId)
        );
    }

    /// <summary>
    /// Actor model §6.8: a failure after Closing does not change the result of any destroy. The
    /// authority stays Closing and a later destroy does not run the steps again.
    /// </summary>
    [Fact]
    public async Task ActorDestroy_NativeFailure_KeepsClosingAndTheNativeRef()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var locationRuntime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(locationRuntime, resolvers);
        await CreateTrackedActorOwnershipAsync(
            store,
            locationRuntime.OwnerId,
            lifecycle.ActorOwnership,
            "probe",
            "actor-destroy-native-retry",
            RoutingId.From("actor-node"),
            CancellationToken.None
        );

        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode
        {
            DestroyFailure = new InvalidOperationException("native destroy failed"),
        };
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            lifecycle,
            new ZLinkBoundSessionService(runtime)
        );
        var state = sessions.GetOrCreateState("actor-destroy-native-retry");
        var context = state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                "mesh",
                state.NativeActorRef?.Generation ?? 1UL,
                state.SpotId,
                new ZLinkBoundSessionService(runtime)
            )
        );
        var actor = new CreationProbeActor(context);
        var nativeActor = new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1);
        state.BindActorInstance(actor);
        state.BindNativeActorRef(nativeActor);

        await sessions.DestroyActorAsync(node.RoutingId, actor);
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ActorDestroyTerminal.WaitAsync(state)
        );

        Assert.Equal("native destroy failed", failure.Message);
        Assert.Equal(nativeActor, state.NativeActorRef);
        Assert.True(await IsActorClosingAsync(store, state.ActorId));
        Assert.Null(await sessions.FindActorAsync(state.ActorId));
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await state.GetOrStartActorCreationAsync(
                "probe",
                false,
                () => Task.FromResult<IZLinkActor>(actor),
                CancellationToken.None
            )
        );
        Assert.Throws<ZLinkFrameworkException>(() => state.BindActorInstance(actor));
        Assert.Throws<ZLinkFrameworkException>(() =>
            state.BindSession(node.RoutingId, RoutingId.From("session"), "binding")
        );
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None)
        );

        node.DestroyFailure = null;
        await sessions.DestroyActorAsync(node.RoutingId, actor);

        Assert.Single(node.DestroyedActors);
        Assert.True(await IsActorClosingAsync(store, state.ActorId));
    }

    private static async Task<bool> IsActorClosingAsync(
        IZLinkLocationRepository store,
        string actorId
    ) =>
        await AuthorityLocationTestFixture.ReadActorAsync(store, actorId)
            is ZLinkAuthorityReadResult.Found found
        && ZLinkActorAuthorityPayloadCodec.IsClosing(found.Snapshot);

    [Fact]
    public async Task OwnershipLoss_NativeFailure_KeepsQuarantinedStateUntilReconciliationCompletes()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var locationRuntime = new ZLinkLocationRuntime(options, store, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(locationRuntime, resolvers);
        await CreateTrackedActorOwnershipAsync(
            store,
            locationRuntime.OwnerId,
            lifecycle.ActorOwnership,
            "probe",
            "actor-ownership-loss-retry",
            RoutingId.From("actor-node"),
            CancellationToken.None
        );

        var retryStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowRetry = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var destroyAttempts = 0;
        var node = new CapturingSpotNode
        {
            DestroyHandler = async (_, cancellationToken) =>
            {
                if (Interlocked.Increment(ref destroyAttempts) == 1)
                    throw new InvalidOperationException("native destroy failed");

                retryStarted.TrySetResult();
                await allowRetry.Task.WaitAsync(cancellationToken);
            },
        };
        node.SetRoutingId(RoutingId.From("actor-node"));
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            lifecycle,
            new ZLinkBoundSessionService(runtime)
        );
        var state = sessions.GetOrCreateState("actor-ownership-loss-retry");
        var context = state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                "mesh",
                state.NativeActorRef?.Generation ?? 1UL,
                state.SpotId,
                new ZLinkBoundSessionService(runtime)
            )
        );
        var actor = new CreationProbeActor(context);
        var nativeActor = new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1);
        state.BindActorInstance(actor);
        state.BindNativeActorRef(nativeActor);

        await sessions.DeactivateActorOnOwnershipLossAsync(state.ActorId);
        var retry = sessions.DeactivateActorOnOwnershipLossAsync(state.ActorId).AsTask();
        await retryStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(nativeActor, state.NativeActorRef);
        Assert.True(state.IsTeardownPending);
        Assert.Null(await sessions.FindActorAsync(state.ActorId));
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await AuthorityLocationTestFixture.ReadActorAsync(store, state.ActorId)
        );

        allowRetry.TrySetResult();
        await retry.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(state.IsTeardownPending);
        Assert.Null(state.NativeActorRef);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await AuthorityLocationTestFixture.ReadActorAsync(store, state.ActorId)
        );
        Assert.Equal(2, node.DestroyedActors.Count);
    }

    [Fact]
    public async Task ActorDestroy_ReleaseFailure_KeepsClosingAndTheActorState()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var actorStore = new FailOnceRemoveActorStore(store);
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var locationRuntime = new ZLinkLocationRuntime(options, actorStore, time);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            new ZLinkOwnerLeaseTracker(store, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(locationRuntime, resolvers);
        await CreateTrackedActorOwnershipAsync(
            store,
            locationRuntime.OwnerId,
            lifecycle.ActorOwnership,
            "probe",
            "actor-destroy-retry",
            RoutingId.From("actor-node"),
            CancellationToken.None
        );

        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("actor-node"));
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            lifecycle,
            new ZLinkBoundSessionService(runtime)
        );
        var state = sessions.GetOrCreateState("actor-destroy-retry");
        var context = state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                "mesh",
                state.NativeActorRef?.Generation ?? 1UL,
                state.SpotId,
                new ZLinkBoundSessionService(runtime)
            )
        );
        var actor = new CreationProbeActor(context);
        state.BindActorInstance(actor);
        state.BindNativeActorRef(new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1));

        await sessions.DestroyActorAsync(node.RoutingId, actor);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ActorDestroyTerminal.WaitAsync(state)
        );

        Assert.False(sessions.TryGetCreatedActorState(state.ActorId, out _));
        Assert.NotNull(state.NativeActorRef);
        Assert.True(state.IsTeardownPending);
        Assert.Single(node.DestroyedActors);

        await sessions.DestroyActorAsync(node.RoutingId, actor);

        Assert.False(sessions.TryGetCreatedActorState(state.ActorId, out _));
        Assert.Single(node.DestroyedActors);
        Assert.True(await IsActorClosingAsync(store, state.ActorId));
    }

    [Fact]
    public async Task ConcurrentActorDestroy_FromCurrentTurn_JoinsOneTeardown()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("actor-node"));
        var destroyStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDestroy = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        node.DestroyHandler = async (_, cancellationToken) =>
        {
            destroyStarted.TrySetResult();
            await releaseDestroy.Task.WaitAsync(cancellationToken);
        };
        var registration = new ZLinkFrameworkRegistration
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(1),
        };
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime)
        );
        var state = sessions.GetOrCreateState("actor-destroy-concurrent");
        var context = state.GetOrCreateContext(() =>
            new ZLinkActorContext(
                runtime,
                state,
                "mesh",
                state.NativeActorRef?.Generation ?? 1UL,
                state.SpotId,
                new ZLinkBoundSessionService(runtime)
            )
        );
        var actor = new CreationProbeActor(context);
        state.BindActorInstance(actor);
        state.BindNativeActorRef(new ZLinkBackendActorRef(node.RoutingId, state.ActorId, 1));

        try
        {
            var first = state
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        await sessions.DestroyActorAsync(node.RoutingId, actor);
                        Assert.False(destroyStarted.Task.IsCompleted);
                    },
                    CancellationToken.None
                )
                .AsTask();
            await first.WaitAsync(TimeSpan.FromSeconds(5));
            await destroyStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(state.IsTeardownPending);
            await sessions
                .DestroyActorAsync(node.RoutingId, actor)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(state.IsTeardownPending);
            releaseDestroy.TrySetResult();

            await ActorDestroyTerminal.WaitAsync(state);
            Assert.Single(node.DestroyedActors);
            Assert.False(state.IsTeardownPending);
        }
        finally
        {
            releaseDestroy.TrySetResult();
            await state.InvalidateRuntimeGenerationAfterDispatchesAsync();
        }
    }

    [Fact]
    public async Task ActorDestroy_DuringBoundRequest_IsDeferredUntilReplyFinalization()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actorRef = new ZLinkBackendActorRef(
                RoutingId.From("entry-node"),
                "actor-destroy-after-reply",
                1
            );
            var actor = RegisterProbeActor(runtime, actorRef);
            node.BeforeNoBindReply = _ => node.LifecycleEvents.Enqueue("reply");
            node.BeforeDestroy = _ => node.LifecycleEvents.Enqueue("destroy");
            var parts = CreateActorRequestParts(
                actorRef,
                "destroy-request",
                "destroy",
                requestId: 81,
                flags: 1
            );

            await DispatchEntryActorPartsAsync(runtime, parts, CancellationToken.None);
            await ActorDestroyTerminal.WaitAsync(runtime, actor.ActorId);

            Assert.Single(node.DestroyedActors);
            Assert.Null(await runtime.FindActorAsync(actor.ActorId));
            Assert.Equal(new[] { "reply", "destroy" }, node.LifecycleEvents.ToArray());
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorDestroy_DuringBoundRequest_RejectsPreCancelledCall()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actorRef = new ZLinkBackendActorRef(
                RoutingId.From("entry-node"),
                "actor-destroy-cancelled",
                1
            );
            var actor = RegisterProbeActor(runtime, actorRef);
            var activation =
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation
                ?? throw new InvalidOperationException("Entry Spot activation was not created.");
            await using var dispatch = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId);
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await activation.DestroyActorAsync(actor, cancelled.Token)
            );
            await dispatch.DrainAsync(CancellationToken.None);

            Assert.Empty(node.DestroyedActors);
            Assert.Same(actor, await runtime.FindActorAsync(actor.ActorId));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void MeshRecordAdapter_PreservesDirectRouteIdentityAndFences()
    {
        var sourceNode = RoutingId.From("source-node");
        var actor = new ActorRef("actor-forward", 7, "mesh-a", RoutingId.From("old-owner"));
        var operationId = new MeshOperationId(11, 12);
        using var batch = new MeshReceiveBatch();
        batch.Add(
            new MeshReceiveRecord(
                MeshRecordKind.ActorRequest,
                MeshReadyDomains.Application,
                sourceNode,
                "source-spot",
                1,
                actor,
                operationId,
                MeshOperationKind.ActorRequest,
                channelName: null,
                topic: null,
                applicationMetadata: null,
                partOffset: 0,
                partCount: 2,
                terminalResult: 0,
                failureErrno: 0,
                kindData: null,
                targetNodeGeneration: 21,
                authorityOwnerGeneration: 22,
                ownerLeaseGeneration: 23,
                messageFollowHopCount: 7,
                deadlineUnixMs: ulong.MaxValue
            ),
            [
                Message.From(Encoding.UTF8.GetBytes("header")),
                Message.From(Encoding.UTF8.GetBytes("body")),
            ]
        );

        var parts = ZLinkMeshRecordAdapters.ToActorParts(batch, 0, batch[0], requestId: 91);
        try
        {
            Assert.Equal(2, parts.Count);
            Assert.All(
                parts,
                part =>
                {
                    Assert.Equal(operationId, part.RouteContext.OperationId);
                    Assert.Equal((byte)7, part.RouteContext.MessageFollowHopCount);
                    Assert.Equal(21ul, part.RouteContext.TargetNodeGeneration);
                    Assert.Equal(22ul, part.RouteContext.AuthorityOwnerGeneration);
                    Assert.Equal(23ul, part.RouteContext.OwnerLeaseGeneration);
                    Assert.Equal(0ul, part.RouteContext.DeadlineUnixMs);
                    Assert.Equal(91ul, part.RouteContext.ReplyRequestId);
                    Assert.Equal(1u, part.RouteContext.ReplyFlags);
                    Assert.Equal(91ul, part.RequestId);
                    Assert.Equal(1u, part.Flags);
                }
            );
        }
        finally
        {
            foreach (var part in parts)
                part.Message.Dispose();
        }
    }

    [Fact]
    public void MeshRecordAdapter_RejectsDeadlineAboveSignedRangeUnlessItIsCoreSentinel()
    {
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkMeshRecordAdapters.NormalizeDeadline(checked((ulong)long.MaxValue + 1))
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, error.Kind);
        Assert.Equal(0ul, ZLinkMeshRecordAdapters.NormalizeDeadline(ulong.MaxValue));
    }

    [Fact]
    public async Task Source_commit_without_a_first_target_fence_releases_copies_and_rejects_late_messages()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var target = new ZLinkBackendActorRef(
                RoutingId.From("first-target"),
                actorRef.ActorId,
                actorRef.Generation
            );
            state.Handoff.BeginCapture();
            using (
                var frame = CreateRelocationRequestFrame(
                    actorRef,
                    RoutingId.From("caller"),
                    requestId: 711,
                    _ => SubmitResult.Ok
                )
            )
            {
                ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(runtime, "entry", frame);
                Assert.Equal(
                    ZLinkActorHandoffCaptureResult.Captured,
                    state.Handoff.TryCapture(frame)
                );
            }
            Assert.Single(state.Handoff.SnapshotFrames());
            var replies = new List<byte[]>();
            using (
                var frame = CreateRelocationRequestFrame(
                    actorRef,
                    RoutingId.From("caller"),
                    requestId: 712,
                    parts =>
                    {
                        replies.Add(Assert.Single(parts).ToArray());
                        return SubmitResult.Ok;
                    }
                )
            )
            {
                ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(runtime, "entry", frame);
                Assert.Equal(
                    ZLinkActorHandoffCaptureResult.Captured,
                    state.Handoff.TryCapture(frame)
                );
            }
            var trailing = state.Handoff.CutoverCaptureToMessageFollow(
                1,
                actorRef,
                target,
                "entry",
                31,
                32,
                41,
                targetAuthorityOwnerGeneration: default,
                51,
                52,
                TimeSpan.FromSeconds(5)
            );
            Assert.Single(trailing);
            Assert.All(
                await Task.WhenAll(
                    runtime.RelayStandaloneActorRelocationTrailing(state, actorRef, trailing)
                ),
                Assert.True
            );
            Assert.Equal(
                "unavailable",
                DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(replies)).Payload.Code
            );
            Assert.False(state.Handoff.CapturesSourceIngress);
            Assert.Null(state.Handoff.RouteFrame(actorRef, actorRef).MessageFollowRoute);
            state.Handoff.CompleteSourceMigration();

            using var body = Message.From(Encoding.UTF8.GetBytes("late"));
            var error = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorMessageFollowDispatcher.TryFollow(
                    runtime,
                    state,
                    actorRef,
                    RoutingId.From("caller"),
                    default,
                    712,
                    1,
                    default,
                    CreateHeader("late"),
                    body
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Empty(node.MessageFollowParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    public async Task Selected_actor_before_queue_claim_follows_committed_source(
        bool request,
        bool prefix,
        bool detached
    )
    {
        var node = new CapturingSpotNode();
        var sourceProbe = new DispatchProbe();
        var (runtime, target) = await CreateStartedRuntimeAsync(node, dispatchProbe: sourceProbe);
        var actor = target with { NodeRid = RoutingId.From("source") };
        using var sink = new ZLinkRuntimeErrorSink();
        var disposed = false;
        await using var serial = new ZLinkSpotSerialExecutor(
            null!,
            () => disposed,
            CancellationToken.None,
            sink
        );
        try
        {
            var sourceCalls = 0;
            var started = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            RegisterProbeActor(runtime, actor).OnRequest = () =>
            {
                Interlocked.Increment(ref sourceCalls);
                started.TrySetResult();
            };
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var parts = SelectedActorParts(actor, request);
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                parts
            );
            Assert.Equal(1, frames.Count);
            Assert.Same(state, frames[0].AcceptedState);
            Assert.True(frames[0].RouteContext.IsDirectRoute);
            async Task Commit()
            {
                if (prefix)
                    await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                state.Handoff.BeginCapture();
                var seal = await serial.SealRelocationForRetireAsync(
                    false,
                    static () => 0,
                    CancellationToken.None
                );
                Assert.NotNull(seal);
                Assert.Empty(
                    state.Handoff.CutoverCaptureToMessageFollow(
                        0,
                        actor,
                        target,
                        "entry",
                        1,
                        2,
                        1,
                        2,
                        1,
                        2,
                        TimeSpan.FromSeconds(15)
                    )
                );
                Assert.True((await serial.TryCommitRelocationAsync(seal)).Succeeded);
                Assert.Equal(
                    ZLinkActorFrameRoute.MessageFollow,
                    state.Handoff.RouteFrame(actor, actor).Route
                );
            }

            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            var completions = 0;
            var prefixReplies = 0;
            void Complete() => Interlocked.Increment(ref completions);
            if (prefix)
            {
                var earlier = SelectedActorParts(actor, true, 42);
                earlier[0] = earlier[0] with
                {
                    DirectReply = _ =>
                    {
                        Interlocked.Increment(ref prefixReplies);
                        return SubmitResult.Ok;
                    },
                };
                var first = ZLinkActorHandoffIngress.CaptureMovingFrames(
                    ZLinkApplicationJobOrigin.Remote,
                    runtime,
                    "entry",
                    earlier
                );
                frames = new ZLinkSpotActorFrameBatch(
                    new CutBetweenFrames(first[0], frames[0], Commit),
                    Complete
                );
            }
            else
            {
                await Commit();
                frames = frames.WithCompletion(Complete);
            }
            if (detached)
            {
                disposed = true;
                var done = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                Assert.True(
                    serial.TryRunActorIngress(
                        runtime,
                        async ct =>
                        {
                            await pipeline.DispatchAsync(frames, serial, ct);
                            done.SetResult();
                        }
                    )
                );
                await done.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            else
                await pipeline.DispatchAsync(frames, serial, CancellationToken.None);
            await node.FinalPartAttempted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, completions);
            Assert.Equal(prefix ? 1 : 0, sourceCalls);
            Assert.Equal(sourceCalls, prefixReplies);
            Assert.Empty(node.NoBindReplies);
            Assert.Empty(sourceProbe.Events);
            Assert.Equal(target, node.LastMessageFollowActor);
            Assert.Equal(2, node.MessageFollowParts.Count);
            state.Handoff.CompleteSourceMigration();

            var targetNode = new CapturingSpotNode();
            var probe = new DispatchProbe();
            var (receiver, current) = await CreateStartedRuntimeAsync(
                targetNode,
                dispatchProbe: probe
            );
            try
            {
                Assert.Equal(target, current);
                var calls = 0;
                RegisterProbeActor(receiver, current).OnRequest = () =>
                    Interlocked.Increment(ref calls);
                var received = node
                    .MessageFollowParts.Select(
                        (part, index) =>
                            parts[index] with
                            {
                                Actor = current,
                                Message = Message.From(part.Payload),
                                More = part.HasMore,
                            }
                    )
                    .ToArray();
                await DispatchEntryActorPartsAsync(receiver, received, CancellationToken.None);
                Assert.Equal(request ? 1 : 0, calls);
                Assert.Equal(request ? 0 : 1, probe.Events.Count);
                Assert.Equal(calls, targetNode.NoBindReplies.Count);
                if (request)
                {
                    var reply = Assert.Single(targetNode.NoBindReplies);
                    Assert.Equal(
                        "selected:actor-a",
                        DecodeReplyFrame<ProbeReply>(Assert.Single(reply.Parts)).Payload.Value
                    );
                }
            }
            finally
            {
                await receiver.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CutBetweenFrames(
        ZLinkSpotActorFrame first,
        ZLinkSpotActorFrame last,
        Func<Task> commit
    ) : IReadOnlyList<ZLinkSpotActorFrame>
    {
        public int Count => 2;
        public ZLinkSpotActorFrame this[int index]
        {
            get
            {
                if (index == 0)
                    return first;
                commit().WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                return last;
            }
        }

        public IEnumerator<ZLinkSpotActorFrame> GetEnumerator()
        {
            yield return first;
            yield return last;
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() =>
            GetEnumerator();
    }

    private static ZLinkBackendActorPart[] SelectedActorParts(
        ZLinkBackendActorRef actor,
        bool request,
        ulong id = 43
    ) =>
        CreateActorRequestParts(
                actor,
                request ? "request" : "second",
                "selected",
                request ? id : 0UL,
                1,
                kind: request ? ZlinkStreamMessageKind.Request : ZlinkStreamMessageKind.Send
            )
            .Select(part =>
                part with
                {
                    SourceNodeGeneration = 1,
                    RouteContext = part.RouteContext with
                    {
                        OperationId = new MeshOperationId(11, id),
                        TargetNodeGeneration = 1,
                        AuthorityOwnerGeneration = 1,
                        OwnerLeaseGeneration = 1,
                    },
                }
            )
            .ToArray();

    [Fact]
    public async Task Selected_actor_before_queue_claim_does_not_reopen_a_stopped_runner()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        using var sink = new ZLinkRuntimeErrorSink();
        await using var serial = new ZLinkSpotSerialExecutor(
            null!,
            static () => true,
            CancellationToken.None,
            sink
        );
        try
        {
            Assert.False(
                serial.TryRunActorIngress(runtime, _ => throw new InvalidOperationException())
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Selected_actor_before_queue_claim_does_not_replay_a_failed_reply()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        var state = runtime.GetOrCreateActorState(actor.ActorId);
        try
        {
            var calls = 0;
            RegisterProbeActor(runtime, actor).OnRequest = () => Interlocked.Increment(ref calls);
            var failure = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "reply refused"
            );
            node.BeforeNoBindReply = _ =>
            {
                state.Handoff.BeginCapture();
                throw failure;
            };
            var actual = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                DispatchEntryActorPartsAsync(
                        runtime,
                        SelectedActorParts(actor, true),
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Same(failure, actual);
            Assert.Equal(1, calls);
            Assert.Empty(state.Handoff.SnapshotFrames());
        }
        finally
        {
            state.Handoff.AbortCapture();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Selected_actor_before_queue_claim_runs_once_after_abort()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        using var sink = new ZLinkRuntimeErrorSink();
        await using var serial = new ZLinkSpotSerialExecutor(
            null!,
            static () => false,
            CancellationToken.None,
            sink
        );
        try
        {
            var calls = 0;
            RegisterProbeActor(runtime, actor).OnRequest = () => Interlocked.Increment(ref calls);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                SelectedActorParts(actor, true)
            );
            state.Handoff.BeginCapture();
            var seal = await serial.TrySealRelocationAsync();
            Assert.NotNull(seal);
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            await pipeline.DispatchAsync(frames, serial, CancellationToken.None);
            Assert.Single(state.Handoff.SnapshotFrames());
            Assert.Equal(0, calls);
            Assert.True(await serial.TryAbortRelocationAsync(seal));
            Task? restored = null;
            state.Handoff.AbortCapture(
                (frame, start) =>
                    restored = runtime.AdmitActorHandoffFrame(state, frame, start, "entry")
            );
            Assert.NotNull(restored);
            await restored.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, calls);
            Assert.Single(node.NoBindReplies);
            Assert.Empty(node.MessageFollowParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Source_commit_with_the_current_first_target_fence_follows_to_that_target()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var source = new ZLinkBackendActorRef(
                RoutingId.From("old-owner"),
                actorRef.ActorId,
                actorRef.Generation
            );
            var target = actorRef;
            state.Handoff.BeginCapture();
            Assert.Empty(
                state.Handoff.CutoverCaptureToMessageFollow(
                    0,
                    source,
                    target,
                    "entry",
                    31,
                    32,
                    41,
                    42,
                    51,
                    52,
                    TimeSpan.FromSeconds(5)
                )
            );
            var route = Assert.IsType<ZLinkActorMessageFollowRoute>(
                state.Handoff.RouteFrame(source, source).MessageFollowRoute
            );
            Assert.Equal(42UL, route.TargetAuthorityOwnerGeneration);
            using var body = Message.From(Encoding.UTF8.GetBytes("late"));
            Assert.True(
                await runtime.ActorMessageFollower.EnqueueTracked(
                    route,
                    actorRef.NodeRid,
                    RoutingId.From("session"),
                    712,
                    0,
                    default,
                    CreateHeader("late"),
                    body
                )
            );
            Assert.Equal(target, node.LastMessageFollowActor);
            Assert.Equal(Encoding.UTF8.GetBytes("late"), node.MessageFollowParts[1].Payload);
            state.Handoff.CompleteSourceMigration();
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorMessageFollowDispatcher_RejectsDirectRouteAtEightHops()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var state = runtime.GetOrCreateActorState("actor-hop-limit");
            var source = new ZLinkBackendActorRef(
                RoutingId.From("old-owner"),
                "actor-hop-limit",
                3
            );
            var target = new ZLinkBackendActorRef(
                RoutingId.From("new-owner"),
                "actor-hop-limit",
                4
            );
            state.Handoff.BeginCapture();
            state.Handoff.CutoverCaptureToMessageFollow(
                committedFrameCount: 0,
                sourceActor: source,
                targetActor: target,
                targetMeshName: "mesh-a",
                sourceNodeGeneration: 31,
                targetNodeGeneration: 32,
                sourceAuthorityOwnerGeneration: 41,
                targetAuthorityOwnerGeneration: 42,
                sourceOwnerLeaseGeneration: 51,
                targetOwnerLeaseGeneration: 52,
                TimeSpan.FromSeconds(5)
            );

            using var body = Message.From(Encoding.UTF8.GetBytes("body"));

            var exception = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorMessageFollowDispatcher.TryFollow(
                    runtime,
                    state,
                    source,
                    RoutingId.From("caller-node"),
                    default,
                    requestId: 61,
                    flags: 1,
                    routeContext: new ZLinkBackendActorRouteContext(
                        new MeshOperationId(71, 72),
                        MessageFollowHopCount: 8,
                        TargetNodeGeneration: 31,
                        AuthorityOwnerGeneration: 41,
                        OwnerLeaseGeneration: 51,
                        ReplyRequestId: 61,
                        ReplyFlags: 1
                    ),
                    header: CreateHeader("hop-limit"),
                    body: body
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, exception.Kind);
            Assert.Empty(node.MessageFollowParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task InvalidMessageFollowFallback_PreservesPumpCaptureOrder()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var sourceActor = new ZLinkBackendActorRef(
                node.RoutingId,
                "actor-invalid-follow-capture",
                17
            );
            var targetActor = new ZLinkBackendActorRef(
                RoutingId.From("target-node"),
                sourceActor.ActorId,
                18
            );
            var actor = RegisterProbeActor(runtime, sourceActor);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            state.Handoff.BeginCapture();
            state.Handoff.CutoverCaptureToMessageFollow(
                committedFrameCount: 0,
                sourceActor: sourceActor,
                targetActor: targetActor,
                targetMeshName: "mesh-a",
                sourceNodeGeneration: 43,
                targetNodeGeneration: 44,
                sourceAuthorityOwnerGeneration: 47,
                targetAuthorityOwnerGeneration: 48,
                sourceOwnerLeaseGeneration: 53,
                targetOwnerLeaseGeneration: 54,
                TimeSpan.FromSeconds(5)
            );

            state.Handoff.CompleteSourceMigration();
            state.Handoff.BeginCapture();

            var source = new ZLinkServiceWireCodec.RequestSourceFence(
                "caller-owner",
                19,
                RoutingId.From("caller-node"),
                23
            );
            var firstMessages = new[]
            {
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(CreateHeader("first")).Span),
                Message.From("first-body"),
            };
            var secondMessages = new[]
            {
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(CreateHeader("second")).Span),
                Message.From("second-body"),
            };
            var parts = CreateStaleManagedParts(
                    sourceActor,
                    source,
                    new MeshOperationId(29, 31),
                    firstMessages,
                    flags: 0,
                    messageFollowHopCount: 8
                )
                .Concat(
                    CreateStaleManagedParts(
                        sourceActor,
                        source,
                        new MeshOperationId(37, 41),
                        secondMessages,
                        flags: 0,
                        messageFollowHopCount: 8
                    )
                )
                .ToArray();

            using var batch = ZLinkActorHandoffIngress.CaptureMovingFrames(
                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                parts
            );

            Assert.Equal(0, batch.Count);
            var captured = state.Handoff.SnapshotFrames();
            Assert.Equal(
                new[] { "first-body", "second-body" },
                captured.Select(static frame => Encoding.UTF8.GetString(frame.Body))
            );
            Assert.Equal(new long[] { 0, 1 }, captured.Select(static frame => frame.ArrivalIndex));
            state.Handoff.Reset();
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task StaleManagedIngress_CapturesBeforeMessageFollowAndRestoresAbortOrder()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var sourceActor = new ZLinkBackendActorRef(
                node.RoutingId,
                "actor-stale-managed-capture",
                17
            );
            var actor = RegisterProbeActor(runtime, sourceActor);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            state.Handoff.BeginCapture();
            var source = new ZLinkServiceWireCodec.RequestSourceFence(
                "caller-owner",
                19,
                RoutingId.From("caller-node"),
                23
            );
            var requestOperation = new MeshOperationId(29, 31);
            var sendOperation = new MeshOperationId(37, 41);
            var requestHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                new ZlinkStreamRequestSeq(1),
                "capture-request",
                ZlinkStreamMetadata.Empty
            );
            var sendHeader = CreateHeader("capture-send");
            var requestMessages = new[]
            {
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(requestHeader).Span),
                Message.From(Encoding.UTF8.GetBytes("request-body")),
            };
            var sendMessages = new[]
            {
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(sendHeader).Span),
                Message.From(Encoding.UTF8.GetBytes("send-body")),
            };
            var directReplyCount = 0;

            Assert.True(
                ZLinkActorHandoffIngress.TryCaptureOrFollowStaleManagedIngress(
                    runtime,
                    CreateStaleManagedParts(
                        sourceActor,
                        source,
                        requestOperation,
                        requestMessages,
                        flags: 1,
                        directReply: _ =>
                        {
                            Interlocked.Increment(ref directReplyCount);
                            return SubmitResult.Ok;
                        }
                    ),
                    "entry"
                )
            );
            Assert.True(
                ZLinkActorHandoffIngress.TryCaptureOrFollowStaleManagedIngress(
                    runtime,
                    CreateStaleManagedParts(
                        sourceActor,
                        source,
                        sendOperation,
                        sendMessages,
                        flags: 0
                    ),
                    "entry"
                )
            );

            state.Handoff.SealCapture();
            var committed = state.Handoff.FreezeCaptureCommitBoundary();
            Assert.Equal(2, committed.Frames.Count);
            var request = committed.Frames[0];
            var send = committed.Frames[1];
            Assert.Equal(0, request.ArrivalIndex);
            Assert.Equal(1, send.ArrivalIndex);
            Assert.Equal(requestOperation, request.RouteContext.OperationId);
            Assert.Equal(requestOperation.Low, request.RelocationReplyRouteId);
            Assert.False(string.IsNullOrWhiteSpace(request.RouteContext.ReplyCapability));
            Assert.Equal(source, request.RequestSource);
            Assert.Equal(sendOperation, send.RouteContext.OperationId);
            Assert.Equal(0UL, send.RelocationReplyRouteId);
            Assert.Equal(0, Volatile.Read(ref directReplyCount));
            Assert.All(
                requestMessages.Concat(sendMessages),
                message => Assert.True(MessageTestAssertions.IsDisposed(message))
            );

            var restored = state.Handoff.AbortCapture();
            Assert.Equal(new long[] { 0, 1 }, restored.Select(static frame => frame.ArrivalIndex));
            Assert.Equal(
                new[] { "request-body", "send-body" },
                restored.Select(static frame => Encoding.UTF8.GetString(frame.Body))
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task StaleManagedIngress_CanAdmitRejectsEarlyAdmissionWithoutTargetStage()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actorRef = new ZLinkBackendActorRef(node.RoutingId, "actor-stale-no-stage", 41);
            var actor = RegisterProbeActor(runtime, actorRef);
            var ingress = new ActorMessageFollowIngress(
                RoutingId.From("caller-node"),
                43,
                string.Empty,
                new ActorRef(actor.ActorId, actorRef.Generation, "entry", node.RoutingId),
                new MeshOperationId(47, 53),
                0,
                1,
                2,
                1,
                0,
                0,
                default,
                Array.Empty<Message>(),
                null
            )
            {
                EarlyAdmission = new EarlyActorIngressAdmission(
                    static () => false,
                    static () => { },
                    null,
                    CancellationToken.None,
                    static _ => DeliveryDecision.Accepted
                ),
            };

            Assert.False(ZLinkActorHandoffIngress.CanAdmitStaleManagedIngress(runtime, ingress));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task TryCaptureTargetIngress_NotSealedLeavesTargetAdmissionUnset()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actorRef = new ZLinkBackendActorRef(node.RoutingId, "actor-target-not-sealed", 59);
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var source = new ZLinkServiceWireCodec.RequestSourceFence(
                "caller-owner",
                61,
                RoutingId.From("caller-node"),
                67
            );
            var messages = new[]
            {
                Message.From(
                    ZLinkStreamProtocolDefaults.EncodeHeader(CreateHeader("target-send")).Span
                ),
                Message.From(Encoding.UTF8.GetBytes("body")),
            };
            var parts = CreateStaleManagedParts(
                actorRef,
                source,
                new MeshOperationId(71, 73),
                messages,
                flags: 0
            );
            var index = 1;
            Assert.True(
                ZLinkSpotActorFrameReader.TryRead(
                    ZLinkApplicationJobOrigin.Remote,
                    parts,
                    ref index,
                    parts[0],
                    captureFlow: false,
                    out var frame
                )
            );
            try
            {
                Assert.Equal(
                    ZLinkActorHandoffCaptureResult.NotSealed,
                    state.Handoff.TryCaptureTargetIngress(
                        "unsealed-handoff",
                        frame,
                        runtime,
                        "entry",
                        out var authorization
                    )
                );
                Assert.Null(authorization);
                Assert.Null(frame.TargetAdmission);

                // Publication finished between stage lookup and capture. The first
                // delivery claimed the operation before publication.
                var previous = frame.RouteContext.AuthorityOwnerGeneration;
                var current = previous + 1;
                var committed = new ZLinkRelocationOrigin(
                    source.NodeRid,
                    source.NodeGeneration,
                    previous,
                    current,
                    Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
                );
                ZLinkRelocationOrigin? origin = committed with { CommittedOwner = previous };
                var authority = new ObservedAuthority(
                    frame.RouteContext.TargetNodeGeneration,
                    previous,
                    frame.RouteContext.OwnerLeaseGeneration,
                    source.NodeRid,
                    source.NodeGeneration,
                    frame.RouteContext.OperationId,
                    Request: true
                );
                Assert.Equal(
                    DeliveryDecision.Accepted,
                    ZLinkRelocationOrigin.Decide(
                        ref origin,
                        authority,
                        previous,
                        generation: 1,
                        confirmed: committed
                    )
                );
                Assert.Equal(
                    DeliveryDecision.Duplicate,
                    ZLinkRelocationOrigin.Decide(
                        ref origin,
                        authority,
                        previous,
                        generation: 1,
                        confirmed: committed
                    )
                );
                origin = ZLinkRelocationOrigin.Publish(origin, committed);
                var rejected = false;
                var admission = new EarlyActorIngressAdmission(
                    () => ZLinkRelocationOrigin.Matches(ref origin, authority, current),
                    () => rejected = true,
                    null,
                    CancellationToken.None,
                    confirmed =>
                        ZLinkRelocationOrigin.Decide(
                            ref origin,
                            authority,
                            current,
                            generation: 1,
                            confirmed: confirmed
                        )
                );
                Assert.True(admission.IsCurrent());
                Assert.False(ZLinkActorHandoffIngress.Admit(admission, true, committed));
                Assert.False(rejected);
                authority = authority with { Request = false };
                Assert.True(ZLinkActorHandoffIngress.TryAdmitPublishedIngress(admission));
                Assert.False(ZLinkActorHandoffIngress.TryAdmitPublishedIngress(admission));
                Assert.False(rejected);
            }
            finally
            {
                frame.Dispose();
                for (; index < parts.Count; index++)
                    parts[index].Message.Dispose();
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorMessageFollowerToRelay_PreservesExactDirectRouteAndPayload()
    {
        var localNode = new CapturingSpotNode();
        var states = new Dictionary<string, ZLinkActorRuntimeState>(StringComparer.Ordinal);
        var coordinator = new ZLinkActorBoundSessionCoordinator(
            actorId =>
                states.TryGetValue(actorId, out var state)
                    ? state
                    : states[actorId] = new ZLinkActorRuntimeState(actorId),
            () => localNode,
            _ => localNode,
            new ZLinkFrameworkRegistration(),
            () => CancellationToken.None
        );
        (
            ZLinkBackendActorRouteContext Route,
            ulong SourceGeneration,
            ZLinkServiceWireCodec.RequestSourceFence? Source,
            byte[] Header,
            byte[] Body
        )? relayed = null;
        coordinator.RemoteFrameRelayAsync = (
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            route,
            sourceGeneration,
            source,
            _,
            header,
            body,
            _
        ) =>
        {
            relayed = (route, sourceGeneration, source, header, body);
            return ValueTask.CompletedTask;
        };
        var incomingRoute = new ZLinkBackendActorRouteContext(
            new MeshOperationId(81, 82),
            MessageFollowHopCount: 2,
            TargetNodeGeneration: 73,
            AuthorityOwnerGeneration: 74,
            OwnerLeaseGeneration: 75,
            ReplyRequestId: 86,
            ReplyFlags: 87
        );
        var target = new ZLinkBackendActorRef(RoutingId.From("remote-owner"), "actor-relay", 9);
        var messageFollowLease = new ZLinkActorMessageFollowLease(
            TimeProvider.System,
            TimeSpan.FromSeconds(5)
        );
        var messageFollowRoute = new ZLinkActorMessageFollowRoute(
            new ZLinkBackendActorRef(RoutingId.From("old-owner"), "actor-relay", 8),
            target,
            "mesh-a",
            SourceNodeGeneration: 73,
            TargetNodeGeneration: 83,
            SourceAuthorityOwnerGeneration: 74,
            TargetAuthorityOwnerGeneration: 84,
            SourceOwnerLeaseGeneration: 75,
            TargetOwnerLeaseGeneration: 85,
            Lease: messageFollowLease
        );
        var route = ZLinkActorMessageFollower.AdvanceRoute(
            messageFollowRoute,
            incomingRoute,
            requestId: 86,
            flags: 87
        );
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            91,
            RoutingId.From("caller-node"),
            92
        );
        using var header = Message.From(Encoding.UTF8.GetBytes("header"));
        using var body = Message.From(Encoding.UTF8.GetBytes("body"));

        Assert.True(
            await coordinator.ForwardPartAsync(
                target,
                RoutingId.From("caller-node"),
                default,
                header,
                hasMore: true,
                meshName: "mesh-a",
                selectedNode: localNode,
                targetNodeGeneration: 83,
                authorityOwnerGeneration: 84,
                ownerLeaseGeneration: 85,
                routeContext: route,
                sourceNodeGeneration: requestSource.NodeGeneration,
                requestSource: requestSource
            )
        );
        Assert.True(
            await coordinator.ForwardPartAsync(
                target,
                RoutingId.From("caller-node"),
                default,
                body,
                hasMore: false,
                meshName: "mesh-a",
                selectedNode: localNode,
                targetNodeGeneration: 83,
                authorityOwnerGeneration: 84,
                ownerLeaseGeneration: 85,
                routeContext: route,
                sourceNodeGeneration: requestSource.NodeGeneration,
                requestSource: requestSource
            )
        );

        Assert.NotNull(relayed);
        Assert.Equal(route, relayed.Value.Route);
        Assert.Equal(incomingRoute.OperationId, relayed.Value.Route.OperationId);
        Assert.Equal((byte)3, relayed.Value.Route.MessageFollowHopCount);
        Assert.Equal(83ul, relayed.Value.Route.TargetNodeGeneration);
        Assert.Equal(84ul, relayed.Value.Route.AuthorityOwnerGeneration);
        Assert.Equal(85ul, relayed.Value.Route.OwnerLeaseGeneration);
        Assert.Equal(86ul, relayed.Value.Route.ReplyRequestId);
        Assert.Equal(87u, relayed.Value.Route.ReplyFlags);
        Assert.Equal(requestSource.NodeGeneration, relayed.Value.SourceGeneration);
        Assert.Equal(requestSource, relayed.Value.Source);
        Assert.Equal("header", Encoding.UTF8.GetString(relayed.Value.Header));
        Assert.Equal("body", Encoding.UTF8.GetString(relayed.Value.Body));
    }

    [Fact]
    public void MigratedActorSession_RetainsFenceAfterSourceCleanupRegistryRetires()
    {
        var localNode = new CapturingSpotNode();
        var states = new Dictionary<string, ZLinkActorRuntimeState>(StringComparer.Ordinal);
        var coordinator = new ZLinkActorBoundSessionCoordinator(
            actorId =>
                states.TryGetValue(actorId, out var state)
                    ? state
                    : states[actorId] = new ZLinkActorRuntimeState(actorId),
            () => localNode,
            _ => localNode,
            new ZLinkFrameworkRegistration(),
            () => CancellationToken.None
        );
        var actorId = "actor-migrated-session-fence";
        var sessionRid = RoutingId.From("session-migrated");
        var bindingToken = ZLinkActorBoundSessionBindingToken.Native(sessionRid);

        coordinator.BindActorSession(
            actorId,
            RoutingId.From("session-node"),
            sessionRid,
            bindingToken,
            bindingGeneration: 4,
            objectGeneration: 7,
            authorityOwnerGeneration: 11,
            meshName: "mesh-a",
            targetNodeGeneration: 13,
            ownerLeaseGeneration: 17,
            sessionOwnerNodeGeneration: 19
        );

        coordinator.RetireMigratedActorSession(actorId, bindingToken);
        coordinator.CleanupActorSessionsForSession(sessionRid);

        Assert.True(coordinator.TryGetActorBoundSession(actorId, out var retained));
        Assert.Equal(bindingToken, retained.BindingToken);
        Assert.Equal(7UL, retained.ObjectGeneration);
        Assert.Equal(11UL, retained.AuthorityOwnerGeneration);
        Assert.Equal(17UL, retained.OwnerLeaseGeneration);
    }

    [Fact]
    public void ActorMessageFollowerToRelay_RejectsHopLimitWithoutOverflow()
    {
        var lease = new ZLinkActorMessageFollowLease(TimeProvider.System, TimeSpan.FromSeconds(5));
        var route = new ZLinkActorMessageFollowRoute(
            new ZLinkBackendActorRef(RoutingId.From("old-owner"), "actor-relay", 8),
            new ZLinkBackendActorRef(RoutingId.From("new-owner"), "actor-relay", 8),
            "mesh-a",
            SourceNodeGeneration: 73,
            TargetNodeGeneration: 83,
            SourceAuthorityOwnerGeneration: 74,
            TargetAuthorityOwnerGeneration: 84,
            SourceOwnerLeaseGeneration: 75,
            TargetOwnerLeaseGeneration: 85,
            Lease: lease
        );
        var incoming = new ZLinkBackendActorRouteContext(
            new MeshOperationId(81, 82),
            MessageFollowHopCount: 8,
            TargetNodeGeneration: 73,
            AuthorityOwnerGeneration: 74,
            OwnerLeaseGeneration: 75
        );

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkActorMessageFollower.AdvanceRoute(route, incoming, requestId: 86, flags: 87)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, exception.Kind);
    }

    [Fact]
    public void ActorMessageFollower_PreservesBoundOneWayOperationAndFence()
    {
        var lease = new ZLinkActorMessageFollowLease(TimeProvider.System, TimeSpan.FromSeconds(5));
        var route = new ZLinkActorMessageFollowRoute(
            new ZLinkBackendActorRef(RoutingId.From("old-owner"), "actor-bound-follow", 8),
            new ZLinkBackendActorRef(RoutingId.From("new-owner"), "actor-bound-follow", 8),
            "mesh-a",
            SourceNodeGeneration: 73,
            TargetNodeGeneration: 83,
            SourceAuthorityOwnerGeneration: 74,
            TargetAuthorityOwnerGeneration: 84,
            SourceOwnerLeaseGeneration: 75,
            TargetOwnerLeaseGeneration: 85,
            Lease: lease
        );
        var operation = new MeshOperationId(81, 82);
        var incoming = new ZLinkBackendActorRouteContext(
            operation,
            MessageFollowHopCount: 0,
            TargetNodeGeneration: 73,
            AuthorityOwnerGeneration: 74,
            OwnerLeaseGeneration: 75,
            IsBoundSessionRoute: true
        );

        var advanced = ZLinkActorMessageFollower.AdvanceRoute(
            route,
            incoming,
            requestId: 0,
            flags: 0
        );

        Assert.Equal(operation, advanced.OperationId);
        Assert.True(advanced.IsBoundSessionRoute);
        Assert.False(advanced.IsDirectRoute);
        Assert.Equal((ulong)83, advanced.TargetNodeGeneration);
        Assert.Equal((ulong)84, advanced.AuthorityOwnerGeneration);
        Assert.Equal((ulong)85, advanced.OwnerLeaseGeneration);
        Assert.Equal((ulong)0, advanced.ReplyRequestId);
    }

    [Fact]
    public void RemoteActorFrameSource_RequiresExactFence_AndNeverUsesOperationIdAsGeneration()
    {
        var sourceNode = RoutingId.From("caller-node");
        var route = new ZLinkBackendActorRouteContext(
            new MeshOperationId(92, 93),
            MessageFollowHopCount: 1,
            TargetNodeGeneration: 11,
            AuthorityOwnerGeneration: 12,
            OwnerLeaseGeneration: 13
        );

        var missing = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime.ValidateRemoteActorFrameSource(
                "actor-source-fence",
                route,
                sourceNode,
                sourceNodeGeneration: 0,
                requestSource: null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, missing.Kind);

        var mismatched = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime.ValidateRemoteActorFrameSource(
                "actor-source-fence",
                route,
                sourceNode,
                sourceNodeGeneration: 94,
                new ZLinkServiceWireCodec.RequestSourceFence(
                    "caller-owner",
                    95,
                    sourceNode,
                    NodeGeneration: 96
                )
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, mismatched.Kind);

        var exact = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            95,
            sourceNode,
            NodeGeneration: 94
        );
        ZLinkFrameworkRuntime.ValidateRemoteActorFrameSource(
            "actor-source-fence",
            route,
            sourceNode,
            exact.NodeGeneration,
            exact
        );
    }

    /// <summary>
    /// Session-Actor binding §4: the live MeshNode descriptors of the admitted peers
    /// publish this owner token, so the Actor owner can take a Session owner identity
    /// from them.
    /// </summary>
    private sealed class AdmittedPeerDescriptors(
        IZLinkMeshNodeLocationResolver inner,
        CapturingSpotNode node,
        string ownerId,
        long leaseGeneration
    ) : IZLinkMeshNodeLocationResolver
    {
        public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListLiveMeshNodesAsync(
            string meshName,
            CancellationToken cancellationToken = default
        ) =>
            [
                .. await inner
                    .ListLiveMeshNodesAsync(meshName, cancellationToken)
                    .ConfigureAwait(false),
                .. node.AdmittedMeshPeers.Select(peer => new ZLinkMeshNodeDescriptor(
                    meshName,
                    peer.RoutingId,
                    peer.LifecycleGeneration,
                    peer.DescriptorRevision,
                    peer.Endpoint,
                    new Dictionary<string, int>(),
                    "",
                    ownerId,
                    leaseGeneration,
                    DateTimeOffset.UnixEpoch
                )),
            ];
    }

    private static Pb.BoundSessionBind CanonicalBind(
        ZLinkBackendActorRef actor,
        string session,
        ulong generation
    ) =>
        new()
        {
            Correlation = generation,
            Actor = new()
            {
                ActorId = actor.ActorId,
                ActorObjectGeneration = actor.Generation,
                TargetNodeRid = ByteString.CopyFrom(actor.NodeRid.ToBytes()),
                TargetNodeGeneration = 1,
                ExpectedAuthorityOwnerGeneration = 41,
                ExpectedOwnerLeaseGeneration = 51,
            },
            SessionRid = ByteString.CopyFrom(RoutingId.From(session).ToBytes()),
            Binding = new() { Case1 = new() { BindingGeneration = generation } },
        };

    private async Task<(
        ZLinkFrameworkRuntime Runtime,
        CapturingSpotNode Node,
        ZLinkBackendActorRef ActorRef,
        ProbeActor Actor,
        ZLinkActorRuntimeState State,
        RoutingId SessionNode
    )> CreateDuplicateBindFixtureAsync(
        TimeSpan? callbackTimeout = null,
        ZLinkUserSpotExecutionMode? userSpotMode = null,
        TimeProvider? callbackTime = null,
        CapturingSpotNode? nodeOverride = null,
        ZLinkDiagnosticsLevel? messageFlowMode = null
    )
    {
        var node = nodeOverride ?? new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: messageFlowMode,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            ),
            sessionReplacementCallbackTimeout: callbackTimeout,
            joinTimeProvider: callbackTime,
            userSpotType: userSpotMode is null ? null : typeof(JoinTargetSpot),
            userSpotExecutionMode: userSpotMode ?? ZLinkUserSpotExecutionMode.SpotWide
        );
        var actor = RegisterProbeActor(runtime, actorRef);
        var state = runtime.GetOrCreateActorState(actorRef.ActorId);
        var sessionNode = RoutingId.From("session-node-duplicate-bind");
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Discovery,
                MeshPeerState.Admitted,
                sessionNode,
                61,
                1,
                "inproc://session-node-duplicate-bind",
                1,
                0,
                1
            )
        );
        node.SetLocalActorAuthorityFence(actorRef, 41, 51);
        return (runtime, node, actorRef, actor, state, sessionNode);
    }

    private static async Task BindDuplicateSessionAsync(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actorRef,
        RoutingId sessionNode,
        string session,
        ulong generation,
        List<(RequestResult Result, uint Code, string? Message)> replies,
        CancellationToken cancellationToken = default
    ) =>
        await runtime.ApplyBoundSessionBindAsync(
            "entry",
            actorRef.NodeRid,
            sessionNode,
            61,
            CanonicalBind(actorRef, session, generation),
            (result, code, message) => replies.Add((result, code, message)),
            cancellationToken
        );

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task RemoteSessionBind_CallbackRetainsItsExecutionGateAcrossAwait(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var (runtime, _, actorRef, actor, state, sessionNode) =
            await CreateDuplicateBindFixtureAsync(userSpotMode: mode);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var siblingEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replies = new List<(RequestResult Result, uint Code, string? Message)>();
        Task? binding = null;
        Task? sibling = null;
        IZLinkCurrentSpotActivation? callbackActivation = null;
        IZLinkCurrentSpotActivation? continuationActivation = null;
        ZLinkSerialWorkLane? callbackLane = null;
        try
        {
            var created = await runtime.CreateAsync<JoinTargetSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                value => value.SpotId == created.Spot.SpotId
            );
            await activation.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );
            actor.DuplicateBindCallback = async (_, _, _) =>
            {
                Assert.True(state.OwnsCurrentDispatch);
                callbackActivation = ZLinkSpotAmbientContext.CurrentOrDefault;
                callbackLane = ZLinkSerialTurn.Current?.Item.Lane;
                entered.TrySetResult();
                await release.Task;
                Assert.True(state.OwnsCurrentDispatch);
                continuationActivation = ZLinkSpotAmbientContext.CurrentOrDefault;
                return null;
            };
            binding = BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies
            );
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            sibling = activation
                ._serial.ExecuteAsync(
                    (_, _) =>
                    {
                        siblingEntered.TrySetResult();
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            if (mode == ZLinkUserSpotExecutionMode.SpotWide)
            {
                await Assert.ThrowsAsync<TimeoutException>(() =>
                    siblingEntered.Task.WaitAsync(TimeSpan.FromMilliseconds(100))
                );
            }
            else
            {
                await siblingEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            Assert.Same(activation, callbackActivation);
            Assert.Equal(ZLinkSerialWorkLane.Lifecycle, callbackLane);
            Assert.False(binding.IsCompleted);
            Assert.True(state.TryGetBoundSession(out var current));
            Assert.Equal(RoutingId.From("session-current"), current.SessionRid);
            release.TrySetResult();
            await Task.WhenAll(binding, sibling).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Same(activation, continuationActivation);
            Assert.Equal(RequestResult.Ok, replies[^1].Result);
        }
        finally
        {
            release.TrySetResult();
            if (binding is not null)
                await binding;
            if (sibling is not null)
                await sibling;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("first")]
    [InlineData("same")]
    [InlineData("different")]
    public async Task RemoteSessionBind_ActorGate_DependsOnlyOnCallbackInvocation(string scenario)
    {
        var (runtime, node, actorRef, actor, state, sessionNode) =
            await CreateDuplicateBindFixtureAsync();
        var replies = new List<(RequestResult Result, uint Code, string? Message)>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        Task? handler = null;
        Task? binding = null;
        try
        {
            if (scenario != "first")
                await BindDuplicateSessionAsync(
                    runtime,
                    actorRef,
                    sessionNode,
                    "session-current",
                    1,
                    replies
                );
            actor.DuplicateBindCallback = (_, _, _) =>
            {
                Interlocked.Increment(ref calls);
                Assert.True(release.Task.IsCompleted);
                return ValueTask.FromResult<string?>(null);
            };
            handler = state
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            binding = BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                scenario == "same" ? "session-current" : "session-incoming",
                scenario == "same" ? 1UL : 2UL,
                replies
            );
            if (scenario == "different")
            {
                Assert.False(binding.IsCompleted);
                Assert.Equal(0, calls);
                Assert.True(state.TryGetBoundSession(out var current));
                Assert.Equal(RoutingId.From("session-current"), current.SessionRid);
            }
            else
            {
                await binding.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(handler.IsCompleted);
                Assert.Equal(0, calls);
                Assert.Equal(RequestResult.Ok, replies[^1].Result);
                Assert.True(state.TryGetBoundSession(out var current));
                Assert.Equal(
                    RoutingId.From(scenario == "same" ? "session-current" : "session-incoming"),
                    current.SessionRid
                );
            }
            release.TrySetResult();
            await handler.WaitAsync(TimeSpan.FromSeconds(5));
            await binding.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(scenario == "different" ? 1 : 0, calls);
            Assert.Equal(RequestResult.Ok, replies[^1].Result);
        }
        finally
        {
            release.TrySetResult();
            if (handler is not null)
                await handler;
            if (binding is not null)
                await binding;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBind_DuplicateCallback_AcceptsAndReplacesCurrentBinding()
    {
        var (runtime, _, actorRef, actor, state, sessionNode) =
            await CreateDuplicateBindFixtureAsync();
        try
        {
            var replies = new List<(RequestResult Result, uint Code, string? Message)>();
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity? current = null;
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity? incoming = null;
            actor.DuplicateBindCallback = (oldIdentity, newIdentity, _) =>
            {
                current = oldIdentity;
                incoming = newIdentity;
                return ValueTask.FromResult<string?>(null);
            };

            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies
            );

            Assert.Equal(RequestResult.Ok, replies[^1].Result);
            Assert.Equal(new(sessionNode, 61, 1), current);
            Assert.Equal(new(sessionNode, 61, 2), incoming);
            Assert.True(state.TryGetBoundSession(out var bound));
            Assert.Equal(RoutingId.From("session-incoming"), bound.SessionRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBind_DuplicateCallback_RejectsAndKeepsCurrentBinding()
    {
        var (runtime, _, actorRef, actor, state, sessionNode) =
            await CreateDuplicateBindFixtureAsync();
        try
        {
            var replies = new List<(RequestResult Result, uint Code, string? Message)>();
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );
            actor.DuplicateBindCallback = (_, _, _) =>
                ValueTask.FromResult<string?>("already signed in");

            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies
            );

            Assert.Equal(RequestResult.Rejected, replies[^1].Result);
            Assert.Equal("already signed in", replies[^1].Message);
            Assert.True(state.TryGetBoundSession(out var bound));
            Assert.Equal(RoutingId.From("session-current"), bound.SessionRid);

            actor.DuplicateBindCallback = (_, _, _) => ValueTask.FromResult<string?>(string.Empty);
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-empty",
                3,
                replies
            );

            Assert.Equal(RequestResult.Ok, replies[^1].Result);
            Assert.Null(replies[^1].Message);
            Assert.True(state.TryGetBoundSession(out bound));
            Assert.Equal(RoutingId.From("session-empty"), bound.SessionRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBind_DuplicateCallbackTimeout_RejectsAndIgnoresLateAcceptance()
    {
        var (runtime, _, actorRef, actor, state, sessionNode) =
            await CreateDuplicateBindFixtureAsync(TimeSpan.FromMilliseconds(25));
        try
        {
            var replies = new List<(RequestResult Result, uint Code, string? Message)>();
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );
            using var callbackStarted = new ManualResetEventSlim();
            using var callbackCancellation = new ManualResetEventSlim();
            var release = new TaskCompletionSource<string?>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            actor.DuplicateBindCallback = async (_, _, cancellationToken) =>
            {
                callbackStarted.Set();
                using var registration = cancellationToken.Register(callbackCancellation.Set);
                return await release.Task.ConfigureAwait(false);
            };

            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies
            );

            Assert.True(callbackStarted.IsSet);
            Assert.True(callbackCancellation.IsSet);
            Assert.Equal(RequestResult.TimedOut, replies[^1].Result);
            Assert.True(state.TryGetBoundSession(out var bound));
            Assert.Equal(RoutingId.From("session-current"), bound.SessionRid);
            release.SetResult(null);
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.True(state.TryGetBoundSession(out bound));
            Assert.Equal(RoutingId.From("session-current"), bound.SessionRid);
            AssertBindFailure(replies[^1], Pb.FrameworkErrorCode.Unspecified, null);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBind_WithoutDuplicateCallback_PreservesLaterSessionWins()
    {
        var (runtime, _, actorRef, _, state, sessionNode) = await CreateDuplicateBindFixtureAsync();
        try
        {
            var replies = new List<(RequestResult Result, uint Code, string? Message)>();
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies
            );

            Assert.Equal(RequestResult.Ok, replies[^1].Result);
            Assert.True(state.TryGetBoundSession(out var bound));
            Assert.Equal(RoutingId.From("session-incoming"), bound.SessionRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBind_WithoutDuplicateCallback_DoesNotWaitForPreviousSessionDisconnect()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            )
        );
        var state = runtime.GetOrCreateActorState(actorRef.ActorId);
        state.BindNativeActorRef(actorRef);
        var actorCreation = await state.GetOrStartActorCreationAsync(
            "probe",
            failIfExists: false,
            () =>
            {
                var context = state.GetOrCreateContext(() =>
                    new ZLinkActorContext(
                        runtime,
                        state,
                        "entry",
                        actorRef.Generation,
                        spotId: null,
                        new ZLinkBoundSessionService(runtime)
                    )
                );
                return Task.FromResult<IZLinkActor>(new CreationProbeActor(context));
            },
            CancellationToken.None
        );
        state.BindActorInstance(await actorCreation.Task);
        var sessionNode = RoutingId.From("session-node-duplicate-bind");
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Discovery,
                MeshPeerState.Admitted,
                sessionNode,
                61,
                1,
                "inproc://session-node-duplicate-bind",
                1,
                0,
                1
            )
        );
        node.SetLocalActorAuthorityFence(actorRef, 41, 51);

        var replies = new List<(RequestResult Result, uint Code, string? Message)>();
        var releaseDisconnect = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var disconnectStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? disconnectTask = null;
        try
        {
            await BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-current",
                1,
                replies
            );

            // Model the prior Session's disconnect callback holding the Actor turn.
            disconnectTask = state
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        disconnectStarted.TrySetResult();
                        await releaseDisconnect.Task.ConfigureAwait(false);
                    },
                    CancellationToken.None
                )
                .AsTask();
            await disconnectStarted.Task;

            using var bindDeadline = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            var deadlineReached = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var deadlineRegistration = bindDeadline.Token.Register(() =>
                deadlineReached.TrySetResult()
            );
            var bindTask = BindDuplicateSessionAsync(
                runtime,
                actorRef,
                sessionNode,
                "session-incoming",
                2,
                replies,
                bindDeadline.Token
            );

            var completion = await Task.WhenAny(bindTask, deadlineReached.Task);
            if (completion == deadlineReached.Task)
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => bindTask);
            Assert.Same(bindTask, completion);
            await bindTask;

            Assert.False(disconnectTask.IsCompleted);
            Assert.Equal(RequestResult.Ok, replies[^1].Result);
            Assert.True(state.TryGetBoundSession(out var bound));
            Assert.Equal(RoutingId.From("session-incoming"), bound.SessionRid);
        }
        finally
        {
            releaseDisconnect.TrySetResult();
            if (disconnectTask is not null)
                await disconnectTask;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBindPublication_OldCleanup_Cannot_Interrupt_The_Owner_Turn()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            )
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var sessionNode = RoutingId.From("session-node-bind-cleanup");
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    sessionNode,
                    61,
                    1,
                    "inproc://session-node-bind-cleanup",
                    1,
                    0,
                    1
                )
            );
            node.SetLocalActorAuthorityFence(actorRef, 41, 51);
            var request = CanonicalBind(actorRef, "session-old", 1);
            await runtime.ApplyBoundSessionBindAsync(
                "entry",
                actorRef.NodeRid,
                sessionNode,
                61,
                request,
                static (_, _, _) => { },
                CancellationToken.None
            );
            Assert.True(state.TryGetBoundSession(out var oldBinding));
            var oldToken = oldBinding.BindingToken;
            ZLinkStateLane? publicationLane = null;
            Task cleanup = Task.CompletedTask;
            var readCount = 0;
            node.AfterLocalActorAuthorityRead = (_, _) =>
            {
                if (++readCount != 2)
                    return;
                publicationLane = ZLinkStateLane.Current;
                // The existing authority-reader double places old cleanup at the
                // acceptance boundary. A single owner turn queues it after install.
                using (ExecutionContext.SuppressFlow())
                    cleanup = Task.Run(() => state.UnbindSession(oldToken));
            };
            var newRequest = request.Clone();
            newRequest.SessionRid = ByteString.CopyFromUtf8("session-new");
            newRequest.Binding.Case1.BindingGeneration = 2;
            await runtime.ApplyBoundSessionBindAsync(
                "entry",
                actorRef.NodeRid,
                sessionNode,
                61,
                newRequest,
                static (_, _, _) => { },
                CancellationToken.None
            );
            await cleanup;
            Assert.NotNull(publicationLane);

            Assert.True(state.TryGetBoundSession(out var current));
            Assert.Equal(2UL, current.BindingGeneration);
            Assert.Equal(1, state.SessionBindingTombstoneCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBindPublication_IgnoresOwnerLeaseChange()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            )
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            const ulong authorityGeneration = 41;
            node.SetLocalActorAuthorityFence(actorRef, authorityGeneration, 51);
            node.AfterLocalActorAuthorityRead = (read, actor) =>
            {
                if (read == 1)
                    node.SetLocalActorAuthorityFence(actor, authorityGeneration, 52);
            };
            var sessionNode = RoutingId.From("session-node-bind-publication");
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    sessionNode,
                    61,
                    1,
                    "inproc://session-node-bind-publication",
                    1,
                    0,
                    1
                )
            );
            var request = CanonicalBind(actorRef, "session-bind-publication", 1);

            await runtime.ApplyBoundSessionBindAsync(
                "entry",
                actorRef.NodeRid,
                sessionNode,
                61,
                request,
                static (_, _, _) => { },
                CancellationToken.None
            );

            Assert.True(runtime.TryGetActorBoundSession(actorRef.ActorId, out var bound));
            Assert.Equal(authorityGeneration, bound.AuthorityOwnerGeneration);
            Assert.Equal(51UL, bound.OwnerLeaseGeneration);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RemoteSessionBindPublication_Rejects_Destroyed_Or_Migrated_Actor(
        bool migrated
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            )
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            node.SetLocalActorAuthorityFence(actorRef, 41, 51);
            var sessionNode = RoutingId.From("session-node-bind-terminal");
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    sessionNode,
                    61,
                    1,
                    "inproc://session-node-bind-terminal",
                    1,
                    0,
                    1
                )
            );
            var request = CanonicalBind(actorRef, "session-terminal", 1);
            await runtime.ApplyBoundSessionBindAsync(
                "entry",
                actorRef.NodeRid,
                sessionNode,
                61,
                request,
                static (_, _, _) => { },
                CancellationToken.None
            );
            if (migrated)
            {
                var target = new ZLinkBackendActorRef(
                    RoutingId.From("target-node"),
                    actorRef.ActorId,
                    actorRef.Generation
                );
                state.Handoff.BeginCapture();
                _ = state.Handoff.CutoverCaptureToMessageFollow(
                    0,
                    actorRef,
                    target,
                    "entry",
                    sourceNodeGeneration: 1,
                    targetNodeGeneration: 1,
                    sourceAuthorityOwnerGeneration: 41,
                    targetAuthorityOwnerGeneration: 42,
                    sourceOwnerLeaseGeneration: 51,
                    targetOwnerLeaseGeneration: 52,
                    TimeSpan.FromSeconds(1)
                );
            }
            var retired = false;
            node.AfterLocalActorAuthorityRead = (_, _) =>
            {
                if (retired)
                    return;
                retired = true;
                if (migrated)
                    state.RetireMigratedActorInstance(actorRef);
                else
                    state.ClearAfterDestroy();
            };
            var newRequest = request.Clone();
            newRequest.Binding.Case1.BindingGeneration = 2;
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                runtime
                    .ApplyBoundSessionBindAsync(
                        "entry",
                        actorRef.NodeRid,
                        sessionNode,
                        61,
                        newRequest,
                        static (_, _, _) => { },
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal(migrated, state.TryGetBoundSession(out var retained));
            if (migrated)
                Assert.Equal(1UL, retained.BindingGeneration);
            Assert.Equal(0, state.SessionBindingTombstoneCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteSessionBindPublication_StillRejectsAuthorityChange()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            meshResolverWrapper: resolver => new AdmittedPeerDescriptors(
                resolver,
                node,
                "session-owner",
                71
            )
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            node.SetLocalActorAuthorityFence(actorRef, 41, 51);
            node.AfterLocalActorAuthorityRead = (read, actor) =>
            {
                if (read == 1)
                    node.SetLocalActorAuthorityFence(actor, 42, 52);
            };
            var sessionNode = RoutingId.From("session-node-bind-authority");
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    sessionNode,
                    61,
                    1,
                    "inproc://session-node-bind-authority",
                    1,
                    0,
                    1
                )
            );
            var request = CanonicalBind(actorRef, "session-bind-authority", 1);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                runtime
                    .ApplyBoundSessionBindAsync(
                        "entry",
                        actorRef.NodeRid,
                        sessionNode,
                        61,
                        request,
                        static (_, _, _) => { },
                        CancellationToken.None
                    )
                    .AsTask()
            );

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorSend_ExecutesSameActorFramesInArrivalOrderWhileTheFirstAwaits(
        bool ownerExpired
    )
    {
        var probe = new DispatchProbe();
        var node = new CapturingSpotNode();
        var time = new ManualTimeProvider();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            dispatchProbe: probe,
            locationTimeProvider: time
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var relayNode = RoutingId.From("relay-source-node");
            const ulong relayGeneration = 61;
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    ConnectionIntentId: 1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    relayNode,
                    relayGeneration,
                    DescriptorRevision: 1,
                    Endpoint: "inproc://relay-source-node",
                    ChannelCount: 1,
                    LastError: 0,
                    LastChangedMs: 1
                )
            );
            const ulong authorityGeneration = 41;
            const ulong ownerLeaseGeneration = 51;
            node.SetLocalActorAuthorityFence(actorRef, authorityGeneration, ownerLeaseGeneration);
            var source = new ZLinkServiceWireCodec.RequestSourceFence(
                "caller-owner",
                71,
                RoutingId.From("caller-node"),
                72
            );
            Task Relay(string packetName, ulong operation) =>
                DispatchActorPacketAsync(
                        runtime,
                        actorRef.ActorId,
                        actorRef.Generation,
                        actorRef.NodeRid,
                        1,
                        authorityGeneration,
                        ownerLeaseGeneration,
                        relayNode,
                        relayNode,
                        relayGeneration,
                        relayNode,
                        relayGeneration,
                        default,
                        source with
                        {
                            NodeRid = relayNode,
                            NodeGeneration = relayGeneration,
                        },
                        [],
                        new MeshOperationId(91, operation),
                        1,
                        0,
                        0,
                        null,
                        0,
                        ZLinkStreamProtocolDefaults
                            .EncodeHeader(
                                new ZlinkStreamHeader(
                                    ZlinkStreamMessageKind.Send,
                                    ZlinkStreamCodec.Json,
                                    ZlinkStreamHeaderFlags.None,
                                    null,
                                    packetName,
                                    ZlinkStreamMetadata.Empty
                                )
                            )
                            .ToArray(),
                        ZLinkEnvelopeCodec.EncodeJsonBytes(packetName, typeof(string)),
                        CancellationToken.None
                    )
                    .AsTask();

            if (ownerExpired)
            {
                time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
                var closed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    Relay("second", 1)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
                Assert.Empty(probe.Events);
                return;
            }

            // The second frame for the same Actor arrives through the relay
            // route while the first frame's handler awaits (spec 23 §10.2).
            var first = Relay("first", 1);
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var second = Relay("second", 2);
            Assert.False(second.IsCompleted);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

            probe.ReleaseActorAFirst.SetResult();
            await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(
                new[] { "actor-a:first:start", "actor-a:first:end", "actor-a:second:start" },
                probe.Events.ToArray()
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MovingActorRemoteDirectRequest_PreservesAuthenticatedSourceFenceDuringCapture()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();
            var relayNode = RoutingId.From("relay-source-node");
            const ulong relayGeneration = 61;
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    ConnectionIntentId: 1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    relayNode,
                    relayGeneration,
                    DescriptorRevision: 1,
                    Endpoint: "inproc://relay-source-node",
                    ChannelCount: 1,
                    LastError: 0,
                    LastChangedMs: 1
                )
            );
            const ulong authorityGeneration = 41;
            const ulong ownerLeaseGeneration = 51;
            node.SetLocalActorAuthorityFence(actorRef, authorityGeneration, ownerLeaseGeneration);
            var originalSource = new ZLinkServiceWireCodec.RequestSourceFence(
                "caller-owner",
                71,
                RoutingId.From("caller-node"),
                72
            );
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(73),
                "request",
                ZlinkStreamMetadata.Empty
            );

            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation + 1,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityGeneration,
                ownerLeaseGeneration,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayGeneration,
                originalSource.NodeRid,
                originalSource.NodeGeneration,
                sourceSessionRid: default,
                originalSource,
                Array.Empty<byte>(),
                new MeshOperationId(81, 82),
                messageFollowHopCount: 1,
                replyRequestId: 83,
                replyFlags: 1,
                replyCapability: "reply-capability",
                deadlineUnixMs: ulong.MaxValue,
                ZLinkStreamProtocolDefaults.EncodeHeader(header).ToArray(),
                Encoding.UTF8.GetBytes("payload"),
                CancellationToken.None
            );

            var captured = Assert.Single(state.Handoff.SnapshotFrames());
            Assert.Equal(new MeshOperationId(81, 82), captured.RouteContext.OperationId);
            Assert.Equal(originalSource.NodeGeneration, captured.SourceNodeGeneration);
            Assert.Equal(originalSource, captured.RequestSource);
            Assert.Equal(0ul, captured.RouteContext.DeadlineUnixMs);
            Assert.Equal<ulong>(83, captured.RelocationReplyRouteId);
        }
        finally
        {
            runtime.GetOrCreateActorState(actorRef.ActorId).Handoff.AbortCapture();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Expired_relocation_source_replies_unavailable_once_on_the_saved_direct_route()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var actorState = new ZLinkActorRuntimeState(actorRef.ActorId);
            actorState.BindNativeActorRef(actorRef);
            var replies = new List<byte[]>();
            const ulong requestId = 44;
            var deadlineUnixMs = checked(
                (ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds()
            );
            var saved = runtime.ActorMessageFollower.PreserveDirectReply(
                actorRef.NodeRid,
                actorRef.ActorId,
                requestId,
                deadlineUnixMs,
                parts =>
                {
                    replies.Add(parts.Single().AsReadOnlySpan().ToArray());
                    return SubmitResult.Ok;
                }
            );
            var caller = RoutingId.From("caller-node");
            using var frame = new ZLinkSpotActorFrame(
                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                actorRef,
                actorRef,
                caller,
                RoutingId.From("caller-session"),
                requestId,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(11, requestId),
                    MessageFollowHopCount: 0,
                    TargetNodeGeneration: 1,
                    AuthorityOwnerGeneration: 1,
                    OwnerLeaseGeneration: 1,
                    ReplyRequestId: requestId,
                    ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    ReplyCapability: saved.Capability,
                    DeadlineUnixMs: deadlineUnixMs
                ),
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new ZlinkStreamRequestSeq(requestId),
                    "captured-request",
                    ZlinkStreamMetadata.Empty
                ),
                Message.From([1, 2, 3]),
                1,
                new ZLinkServiceWireCodec.RequestSourceFence("source", 1, caller, 1)
            );
            frame.BindRelocationReplyRoute(requestId);
            actorState.Handoff.BeginCapture();
            Assert.Equal(
                ZLinkActorHandoffCaptureResult.Captured,
                actorState.Handoff.TryCapture(frame)
            );
            actorState.Handoff.SealCapture();
            _ = actorState.Handoff.FreezeCaptureCommitBoundary();

            await runtime.FailStandaloneActorRelocationSourceAsync(actorState, actorRef);
            await runtime.FailStandaloneActorRelocationSourceAsync(actorState, actorRef);

            var reply = Assert.Single(replies);
            Assert.Equal("unavailable", DecodeReplyFrame<ZLinkStreamWireError>(reply).Payload.Code);
            Assert.Equal(
                ZLinkActorFrameRoute.Stale,
                actorState.Handoff.ResolveFrameRoute(actorRef, actorRef, out _)
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RemoteActorFrame_BoundSessionWithoutRouteLease_UsesBindingFenceForStaleHandling()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                GetType(),
                nameof(
                    RemoteActorFrame_BoundSessionWithoutRouteLease_UsesBindingFenceForStaleHandling
                )
            )
        )
            return;
        using var finalizerProbe = new MessageFinalizerProbe();
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            var relayNode = RoutingId.From("session-node");
            var sessionRid = RoutingId.From("session-rid");
            node.AdmittedMeshPeers.Add(
                new MeshNodePeer(
                    1,
                    MeshPeerSource.Discovery,
                    MeshPeerState.Admitted,
                    relayNode,
                    1,
                    1,
                    "inproc://session-node",
                    1,
                    0,
                    1
                )
            );
            RegisterProbeActor(runtime, actorRef);
            runtime.BindActorSession(
                actorRef.ActorId,
                relayNode,
                sessionRid,
                "live-binding",
                bindingGeneration: 2,
                objectGeneration: actorRef.Generation,
                authorityOwnerGeneration: 3,
                meshName: "entry",
                targetNodeGeneration: 1,
                ownerLeaseGeneration: 4,
                sessionOwnerNodeGeneration: 1,
                acceptedHighWater: 1
            );

            var staleMetadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
                new ZLinkActorBoundSessionHandoffFence(
                    actorRef.ActorId,
                    actorRef.Generation,
                    sessionRid,
                    "replaced-binding",
                    BindingGeneration: 1,
                    SessionSequence: 1
                )
            );
            var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
                "session-owner",
                1,
                relayNode,
                NodeGeneration: 1
            );
            var requestHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(7),
                "stale-bound-request",
                ZlinkStreamMetadata.Empty
            );
            var encodedRequestHeader = ZLinkStreamProtocolDefaults
                .EncodeHeader(requestHeader)
                .ToArray();
            var decodedRequestHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                encodedRequestHeader
            );
            Assert.Equal(ZlinkStreamMessageKind.Request, decodedRequestHeader.Kind);
            Assert.NotNull(decodedRequestHeader.RequestSeq);

            var directReplies = new List<byte[]>();
            await ZLinkActorBoundSessionRelay.ReplyStaleActorAsync(
                runtime,
                actorRef,
                relayNode,
                sessionRid,
                requestId: 7,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: "stale-reply",
                decodedRequestHeader,
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "session relay authority identity is stale."
                ),
                CancellationToken.None,
                directReply: parts =>
                {
                    directReplies.Add(parts.Single().AsReadOnlySpan().ToArray());
                    return SubmitResult.Ok;
                }
            );

            var directReply = Assert.Single(directReplies);
            var directReplyPayload = DecodeReplyFrame<ZLinkStreamWireError>(directReply);
            Assert.Equal("unavailable", directReplyPayload.Payload.Code);

            var invalidOperationReplies = new List<byte[]>();
            await ZLinkActorBoundSessionRelay.ReplyStaleActorAsync(
                runtime,
                actorRef,
                relayNode,
                sessionRid,
                requestId: 7,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: "stale-reply",
                decodedRequestHeader,
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "session relay sequence is stale."
                ),
                CancellationToken.None,
                directReply: parts =>
                {
                    invalidOperationReplies.Add(parts.Single().AsReadOnlySpan().ToArray());
                    return SubmitResult.Ok;
                }
            );
            var invalidOperationReply = Assert.Single(invalidOperationReplies);
            Assert.Equal(
                "invalid_operation",
                DecodeReplyFrame<ZLinkStreamWireError>(invalidOperationReply).Payload.Code
            );

            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayNodeGeneration: 1,
                sourceNodeRid: relayNode,
                sourceNodeGeneration: 1,
                sourceSessionRid: sessionRid,
                requestSource,
                staleMetadata,
                new MeshOperationId(81, 82),
                messageFollowHopCount: 0,
                replyRequestId: 7,
                replyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: "stale-reply",
                deadlineUnixMs: ulong.MaxValue,
                encodedRequestHeader,
                Encoding.UTF8.GetBytes("request-body"),
                CancellationToken.None
            );

            Assert.Empty(node.NoBindReplies);
            Assert.Empty(node.BoundSessionReplies);

            var oneWayHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "stale-bound-send",
                ZlinkStreamMetadata.Empty
            );
            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayNodeGeneration: 1,
                sourceNodeRid: relayNode,
                sourceNodeGeneration: 1,
                sourceSessionRid: sessionRid,
                requestSource,
                staleMetadata,
                new MeshOperationId(81, 83),
                messageFollowHopCount: 0,
                replyRequestId: 0,
                replyFlags: 0,
                replyCapability: null,
                deadlineUnixMs: ulong.MaxValue,
                ZLinkStreamProtocolDefaults.EncodeHeader(oneWayHeader).ToArray(),
                Encoding.UTF8.GetBytes("send-body"),
                CancellationToken.None
            );

            Assert.Empty(node.NoBindReplies);
            Assert.Empty(node.ActorSends);

            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayNodeGeneration: 1,
                sourceNodeRid: relayNode,
                sourceNodeGeneration: 1,
                sourceSessionRid: sessionRid,
                requestSource,
                staleMetadata,
                new MeshOperationId(81, 89),
                messageFollowHopCount: 1,
                replyRequestId: 0,
                replyFlags: 0,
                replyCapability: null,
                deadlineUnixMs: ulong.MaxValue,
                ZLinkStreamProtocolDefaults
                    .EncodeHeader(CreateHeader("followed-stale-bound-send"))
                    .ToArray(),
                Encoding.UTF8.GetBytes("send-body"),
                CancellationToken.None
            );
            var followedDrop = Assert.Single(
                observer.Events.Where(flow =>
                    flow.PacketName == "followed-stale-bound-send" && flow.Outcome == "dropped"
                )
            );
            Assert.Equal(nameof(ZLinkFrameworkErrorKind.Unavailable), followedDrop.Detail);
            Assert.Empty(node.NoBindReplies);
            Assert.Empty(node.ActorSends);

            var duplicateSequenceMetadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
                new ZLinkActorBoundSessionHandoffFence(
                    actorRef.ActorId,
                    actorRef.Generation,
                    sessionRid,
                    "live-binding",
                    BindingGeneration: 2,
                    SessionSequence: 1
                )
            );
            var requestFinalizers = await finalizerProbe.CountAsync(async () =>
            {
                await DispatchActorPacketAsync(
                    runtime,
                    actorRef.ActorId,
                    actorRef.Generation,
                    actorRef.NodeRid,
                    targetNodeGeneration: 1,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 4,
                    authenticatedRelayNodeRid: relayNode,
                    relayNodeRid: relayNode,
                    relayNodeGeneration: 1,
                    sourceNodeRid: relayNode,
                    sourceNodeGeneration: 1,
                    sourceSessionRid: sessionRid,
                    requestSource,
                    duplicateSequenceMetadata,
                    new MeshOperationId(81, 84),
                    messageFollowHopCount: 0,
                    replyRequestId: 7,
                    replyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    replyCapability: "stale-reply",
                    deadlineUnixMs: ulong.MaxValue,
                    encodedRequestHeader,
                    Encoding.UTF8.GetBytes("duplicate-sequence-request"),
                    CancellationToken.None
                );
            });
            Assert.Equal(0, requestFinalizers);
            var requestErrors = observer
                .Events.Where(flow =>
                    flow.PacketName == "stale-bound-request"
                    && flow.Outcome == "failed"
                    && flow.Reason == "stale_target"
                    && flow.Action == "reply_error"
                )
                .ToArray();
            Assert.Collection(
                requestErrors,
                flow =>
                    Assert.Contains(
                        "session relay authority identity is stale.",
                        flow.ErrorMessage
                    ),
                flow => Assert.Contains("session relay sequence is stale.", flow.ErrorMessage)
            );
            var sequenceRequestError = requestErrors[1];
            Assert.Equal("stream", sequenceRequestError.Surface);
            Assert.Equal("request", sequenceRequestError.MessageKind);
            Assert.Equal("stale-bound-request", sequenceRequestError.PacketName);
            Assert.Equal(actorRef.ActorId, sequenceRequestError.ActorId);
            Assert.Equal(relayNode.ToHex(), sequenceRequestError.SourceRid);
            Assert.Equal(sessionRid.ToHex(), sequenceRequestError.StreamSessionId);

            var clientDisconnectRequestHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(8),
                ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
                ZlinkStreamMetadata.Empty
            );
            var collisionReplies = new List<byte[]>();
            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayNodeGeneration: 1,
                sourceNodeRid: relayNode,
                sourceNodeGeneration: 1,
                sourceSessionRid: sessionRid,
                requestSource,
                duplicateSequenceMetadata,
                new MeshOperationId(81, 86),
                messageFollowHopCount: 0,
                replyRequestId: 8,
                replyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                replyCapability: "stale-reply",
                deadlineUnixMs: ulong.MaxValue,
                ZLinkStreamProtocolDefaults.EncodeHeader(clientDisconnectRequestHeader).ToArray(),
                Encoding.UTF8.GetBytes("client-disconnect-request"),
                CancellationToken.None,
                collisionReplies.Add
            );
            var disconnectCollisionReply = DecodeReplyFrame<ZLinkStreamWireError>(
                Assert.Single(collisionReplies)
            );
            Assert.Equal(8UL, disconnectCollisionReply.Header.RequestSeq!.Value.Value);
            Assert.Equal("invalid_operation", disconnectCollisionReply.Payload.Code);
            var disconnectCollisionError = Assert.Single(
                observer.Events.Where(flow =>
                    flow.PacketName == ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName
                    && flow.Outcome == "failed"
                    && flow.Reason == "stale_target"
                    && flow.Action == "reply_error"
                )
            );
            Assert.Equal("request", disconnectCollisionError.MessageKind);

            var sendFinalizers = await finalizerProbe.CountAsync(async () =>
            {
                await DispatchActorPacketAsync(
                    runtime,
                    actorRef.ActorId,
                    actorRef.Generation,
                    actorRef.NodeRid,
                    targetNodeGeneration: 1,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 4,
                    authenticatedRelayNodeRid: relayNode,
                    relayNodeRid: relayNode,
                    relayNodeGeneration: 1,
                    sourceNodeRid: relayNode,
                    sourceNodeGeneration: 1,
                    sourceSessionRid: sessionRid,
                    requestSource,
                    duplicateSequenceMetadata,
                    new MeshOperationId(81, 85),
                    messageFollowHopCount: 0,
                    replyRequestId: 0,
                    replyFlags: 0,
                    replyCapability: null,
                    deadlineUnixMs: ulong.MaxValue,
                    ZLinkStreamProtocolDefaults.EncodeHeader(oneWayHeader).ToArray(),
                    Encoding.UTF8.GetBytes("duplicate-sequence-send"),
                    CancellationToken.None
                );
            });
            Assert.Equal(0, sendFinalizers);
            var sendDrops = observer
                .Events.Where(flow =>
                    flow.PacketName == "stale-bound-send"
                    && flow.Outcome == "dropped"
                    && flow.Reason == "stale_target"
                )
                .ToArray();
            Assert.Collection(
                sendDrops,
                flow => Assert.Equal(nameof(ZLinkFrameworkErrorKind.Unavailable), flow.Detail),
                flow => Assert.Null(flow.Detail)
            );
            var sequenceSendDrop = sendDrops[1];
            Assert.Equal("stream", sequenceSendDrop.Surface);
            Assert.Equal("send", sequenceSendDrop.MessageKind);
            Assert.Equal("stale-bound-send", sequenceSendDrop.PacketName);
            Assert.Equal(actorRef.ActorId, sequenceSendDrop.ActorId);
            Assert.Equal(relayNode.ToHex(), sequenceSendDrop.SourceRid);
            Assert.Equal(sessionRid.ToHex(), sequenceSendDrop.StreamSessionId);

            var increasingSequenceMetadata = ZLinkActorBoundSessionHandoffMetadata.Encode(
                new ZLinkActorBoundSessionHandoffFence(
                    actorRef.ActorId,
                    actorRef.Generation,
                    sessionRid,
                    "live-binding",
                    BindingGeneration: 2,
                    SessionSequence: 2
                )
            );
            await DispatchActorPacketAsync(
                runtime,
                actorRef.ActorId,
                actorRef.Generation,
                actorRef.NodeRid,
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4,
                authenticatedRelayNodeRid: relayNode,
                relayNodeRid: relayNode,
                relayNodeGeneration: 1,
                sourceNodeRid: relayNode,
                sourceNodeGeneration: 1,
                sourceSessionRid: sessionRid,
                requestSource,
                increasingSequenceMetadata,
                new MeshOperationId(81, 87),
                messageFollowHopCount: 0,
                replyRequestId: 0,
                replyFlags: 0,
                replyCapability: null,
                deadlineUnixMs: ulong.MaxValue,
                ZLinkStreamProtocolDefaults.EncodeHeader(oneWayHeader).ToArray(),
                Encoding.UTF8.GetBytes("increasing-sequence-send"),
                CancellationToken.None,
                goldenHead: Convert.FromHexString(
                    // Produced by the Java generated ServiceRecord builder.
                    "c20182010a0b0951000000000000001057100022240a076163746f722d6110011a0a656e7472792d6e6f6465"
                        + "210100000000000000280330042a110a0b73657373696f6e2d726964100218023a380a175a4c696e6b467261"
                        + "6d65776f726b4d756c746970617274121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274"
                )
            );
            Assert.True(
                runtime
                    .GetOrCreateActorState(actorRef.ActorId)
                    .TryGetBoundSession(out var acceptedRoute)
            );
            Assert.Equal((ulong)2, acceptedRoute.AcceptedHighWater);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void BoundSessionRelay_RequiresAnExactRequestSourceFence()
    {
        var missing = Assert.Throws<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime.ValidateRemoteActorFrameSource(
                "actor-session-send",
                routeContext: default,
                RoutingId.From("session-node"),
                sourceNodeGeneration: 0,
                requestSource: null
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, missing.Kind);

        ZLinkFrameworkRuntime.ValidateRemoteActorFrameSource(
            "actor-session-send",
            routeContext: default,
            RoutingId.From("session-node"),
            sourceNodeGeneration: 7,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "session-owner",
                8,
                RoutingId.From("session-node"),
                7
            )
        );
    }

    [Fact]
    public async Task SessionActorFullFrameUsesOneBindingOwnedAsyncAdmission()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            node.ActorPacketAttempts.Clear();
            node.ActorPacketResults.Clear();
            node.ActorPacketResults.Enqueue(SubmitResult.Backpressured);
            node.ActorPacketResults.Enqueue(SubmitResult.Ok);
            var sessionRid = RoutingId.From("session-relay-retry");
            var context = new ZLinkSessionContext(
                runtime,
                new ZLinkManagedStream(
                    new RelayStreamSocket(),
                    sessionRid,
                    runtime.Registration.Codecs
                ),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            const string actorId = "actor-relay-retry";
            const string bindingToken = "binding-relay-retry";
            var actor = new ActorRef(actorId, 1, "entry", RoutingId.From("remote-actor-node"));
            var bound = new ZLinkSessionActor(context, actorId, sessionRid, bindingToken);
            _ = runtime.BindSessionActor(
                actorId,
                context,
                bindingToken,
                bound,
                bindingGeneration: 1,
                route: ZLinkSessionBindingRoute.Create(
                    actor,
                    "entry",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 4
                ),
                sessionOwnerNodeGeneration: 5,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            var header = CreateHeader("retry-frame");
            var expectedHeader = ZLinkStreamProtocolDefaults.EncodeHeader(header).ToArray();
            var expectedBody = Encoding.UTF8.GetBytes("body");
            using var body = Message.From(expectedBody);

            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                header,
                body,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );

            Assert.Equal(0, node.NodeSendAsyncCalls);
            Assert.Equal(1, node.ActorPacketAsyncCalls);
            Assert.Equal(2, node.ActorPacketAttempts.Count);
            foreach (var attempt in node.ActorPacketAttempts)
            {
                var relay = ReadActorPacket(attempt, Pb.ServiceRecord.CommandOneofCase.ActorSend);
                Assert.Equal(expectedHeader, relay.Header);
                Assert.Equal(expectedBody, relay.Body);
                var binding = Assert.IsType<Pb.BoundSessionTail>(relay.Record.BoundSession);
                Assert.Equal(actorId, relay.Record.TargetActor.ActorId);
                Assert.Equal(sessionRid, RoutingId.From(binding.SourceSessionRid.Span));
                Assert.Equal<ulong>(1, binding.SourceBindingGeneration);
                Assert.Equal<ulong>(1, binding.SourceSessionSequence);
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SessionRelocationHoldPreservesSendAndRequestFramesAcrossConsecutiveRouteSwitches()
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            observer,
            includeActorFactory: false
        );
        try
        {
            var sessionRid = RoutingId.From("session-relocation-hold");
            var context = new ZLinkSessionContext(
                runtime,
                new ZLinkManagedStream(
                    new RelayStreamSocket(),
                    sessionRid,
                    runtime.Registration.Codecs
                ),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            const string actorId = "actor-relocation-hold";
            const string bindingToken = "binding-relocation-hold";
            var sourceNode = RoutingId.From("source-actor-node");
            var bound = new ZLinkSessionActor(context, actorId, sessionRid, bindingToken);
            _ = runtime.BindSessionActor(
                actorId,
                context,
                bindingToken,
                bound,
                bindingGeneration: 6,
                route: ZLinkSessionBindingRoute.Create(
                    new ActorRef(actorId, 5, "entry", sourceNode),
                    "entry",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 11,
                    ownerLeaseGeneration: 17
                ),
                sessionOwnerNodeGeneration: 1,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 8
            );

            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var sourceBinding)
            );
            var firstSeal = SessionSeal(
                sourceBinding,
                new ZLinkServiceWireCodec.RelocationWireId(8, 1),
                sourceNode,
                sourceNodeGeneration: 2,
                coordinatorLease: 17
            );
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                sourceBinding.MeshName,
                firstSeal,
                CancellationToken.None
            );

            var sendHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "held-send",
                ZlinkStreamMetadata.Empty
            );
            var sendBody = Encoding.UTF8.GetBytes("send-body");
            using var sendPayload = Message.From(sendBody);
            var nodeSendAttempted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            node.OnActorPacket = _ => nodeSendAttempted.TrySetResult();
            var heldSend = context
                .ActorCoordinator.RelayToActorAsync(
                    bound,
                    sendHeader,
                    sendPayload,
                    static (_, _, _) => ValueTask.CompletedTask,
                    CancellationToken.None
                )
                .AsTask();
            await heldSend.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.Empty(node.ActorPacketAttempts);

            var targetOne = RoutingId.From("target-actor-one");
            var firstCommit = SessionCommit(
                firstSeal,
                targetOne,
                targetNodeGeneration: 3,
                targetAuthority: 12,
                targetOwnerLeaseGeneration: 101
            );
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    firstCommit,
                    new ZLinkSessionRelocationAuthenticatedRoute(targetOne, 3, "entry", 12, 101)
                )
            );
            await heldSend;
            await nodeSendAttempted.Task.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.True(
                await runtime.WaitForSessionActorRouteAvailableAsync(
                    actorId,
                    bindingToken,
                    CancellationToken.None
                )
            );

            var sentRelay = ReadActorPacket(
                Assert.Single(node.ActorPacketAttempts),
                Pb.ServiceRecord.CommandOneofCase.ActorSend
            );
            Assert.Equal(sendBody, sentRelay.Body);
            Assert.Equal(
                ZLinkStreamProtocolDefaults.EncodeHeader(sendHeader).ToArray(),
                sentRelay.Header
            );
            Assert.Equal(0UL, sentRelay.Record.Correlation);
            node.ActorPacketAttempts.Clear();

            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var targetOneBinding)
            );
            Assert.Equal(101UL, targetOneBinding.OwnerLeaseGeneration);
            var secondSeal = SessionSeal(
                targetOneBinding,
                new ZLinkServiceWireCodec.RelocationWireId(8, 2),
                targetOne,
                sourceNodeGeneration: 3,
                coordinatorLease: 101
            );
            Assert.Equal(101UL, secondSeal.Actor.OwnerLeaseGeneration);
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                sourceBinding.MeshName,
                secondSeal,
                CancellationToken.None
            );

            var requestHeader = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(77),
                "held-request",
                ZlinkStreamMetadata.Empty
            );
            var requestBody = Encoding.UTF8.GetBytes("request-body");
            using var requestPayload = Message.From(requestBody);
            var rawReplyCalls = 0;
            var heldRequest = context
                .ActorCoordinator.RelayToActorAsync(
                    bound,
                    requestHeader,
                    requestPayload,
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref rawReplyCalls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await Task.Delay(20);
            Assert.False(heldRequest.IsCompleted);
            Assert.Empty(node.ActorPacketAttempts);

            var targetTwo = RoutingId.From("target-actor-two");
            var secondCommit = SessionCommit(
                secondSeal,
                targetTwo,
                targetNodeGeneration: 4,
                targetAuthority: 13,
                targetOwnerLeaseGeneration: 202
            );
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    secondCommit,
                    new ZLinkSessionRelocationAuthenticatedRoute(targetTwo, 4, "entry", 13, 202)
                )
            );
            await heldRequest;

            var requestRelay = ReadActorPacket(
                Assert.Single(node.ActorPacketAttempts),
                Pb.ServiceRecord.CommandOneofCase.ActorRequest
            );
            Assert.Equal(requestBody, requestRelay.Body);
            Assert.Equal(
                ZLinkStreamProtocolDefaults.EncodeHeader(requestHeader).ToArray(),
                requestRelay.Header
            );
            Assert.Equal(requestRelay.Record.OperationId.Low, requestRelay.Record.Correlation);
            Assert.Equal(
                77UL,
                ZLinkStreamProtocolDefaults
                    .DecodeHeader(requestRelay.Header)
                    .RequestSeq!.Value.Value
            );
            Assert.NotNull(node.ActorPacketTerminal);
            Assert.Equal(0, rawReplyCalls);
            Assert.Equal(
                2UL,
                Assert
                    .IsType<Pb.BoundSessionTail>(requestRelay.Record.BoundSession)
                    .SourceSessionSequence
            );
            Assert.True(
                await runtime.WaitForSessionActorRouteAvailableAsync(
                    actorId,
                    bindingToken,
                    CancellationToken.None
                )
            );
            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var targetTwoBinding)
            );
            Assert.Equal(targetTwo, targetTwoBinding.Route.Ref.NodeRid);
            Assert.Equal(202UL, targetTwoBinding.OwnerLeaseGeneration);
            node.ActorPacketAttempts.Clear();

            var thirdSeal = SessionSeal(
                targetTwoBinding,
                new ZLinkServiceWireCodec.RelocationWireId(8, 3),
                targetTwo,
                sourceNodeGeneration: 4,
                coordinatorLease: 202
            );
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                sourceBinding.MeshName,
                thirdSeal,
                CancellationToken.None
            );
            var droppedHeader = sendHeader with { Name = "held-drop" };
            using var droppedPayload = Message.From(sendBody);
            using var flowScope = ZLinkFlowContext.Enter(
                null,
                null,
                captureEnabled: true,
                ZLinkFlowOrigin.Inbound
            );
            var droppedFlowId = ZLinkFlowContext.Current!.Value.FlowId;
            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                droppedHeader,
                droppedPayload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.Empty(node.ActorPacketAttempts);
            node.ActorPacketAsyncFailure = new ZlinkSubmitException(
                ZlinkSubmitException.ErrorCode.NotConnected
            );
            var thirdTarget = RoutingId.From("target-actor-three");
            var thirdCommit = SessionCommit(
                thirdSeal,
                thirdTarget,
                targetNodeGeneration: 5,
                targetAuthority: 14,
                targetOwnerLeaseGeneration: 303
            );
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    thirdCommit,
                    new ZLinkSessionRelocationAuthenticatedRoute(thirdTarget, 5, "entry", 14, 303)
                )
            );
            var dropped = await observer.WaitAsync("dropped", TimeSpan.FromSeconds(2));
            Assert.Equal("dropped", dropped.Phase);
            Assert.Equal("stream", dropped.Surface);
            Assert.Equal("stale_target", dropped.Reason);
            Assert.Equal(droppedFlowId, dropped.FlowId);
            Assert.Single(
                observer.Events.Where(flow =>
                    flow.Outcome == "dropped" && flow.FlowId == droppedFlowId
                )
            );

            Assert.True(
                await runtime.WaitForSessionActorRouteAvailableAsync(
                    actorId,
                    bindingToken,
                    CancellationToken.None
                )
            );
            node.ActorPacketAsyncFailure = null;
            node.ActorPacketAttempts.Clear();
            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var thirdBinding)
            );
            var fourthSeal = SessionSeal(
                thirdBinding,
                new ZLinkServiceWireCodec.RelocationWireId(8, 4),
                thirdTarget,
                sourceNodeGeneration: 5,
                coordinatorLease: 303
            );
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                sourceBinding.MeshName,
                fourthSeal,
                CancellationToken.None
            );
            var errorHeader = sendHeader with { Name = "held-error" };
            using var errorPayload = Message.From(sendBody);
            string errorFlowId;
            using (
                var errorFlow = ZLinkFlowContext.Enter(
                    null,
                    null,
                    captureEnabled: true,
                    ZLinkFlowOrigin.Inbound
                )
            )
            {
                errorFlowId = ZLinkFlowContext.Current!.Value.FlowId;
                await context.ActorCoordinator.RelayToActorAsync(
                    bound,
                    errorHeader,
                    errorPayload,
                    static (_, _, _) => ValueTask.CompletedTask,
                    CancellationToken.None
                );
            }
            using var invalidOperationPayload = Message.From(sendBody);
            string invalidOperationFlowId;
            using (
                var invalidOperationFlow = ZLinkFlowContext.Enter(
                    null,
                    null,
                    captureEnabled: true,
                    ZLinkFlowOrigin.Inbound
                )
            )
            {
                invalidOperationFlowId = ZLinkFlowContext.Current!.Value.FlowId;
                await context.ActorCoordinator.RelayToActorAsync(
                    bound,
                    sendHeader with
                    {
                        Name = "held-invalid-operation",
                    },
                    invalidOperationPayload,
                    static (_, _, _) => ValueTask.CompletedTask,
                    CancellationToken.None
                );
            }
            using var continuedPayload = Message.From(sendBody);
            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                sendHeader with
                {
                    Name = "held-after-error",
                },
                continuedPayload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );
            var reportedError = new TaskCompletionSource<Exception>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            runtime.ErrorSink.UnhandledCallbackException += exception =>
                reportedError.TrySetResult(exception);
            node.ActorPacketAsyncFailures.Enqueue(
                new InvalidOperationException("held relay failed")
            );
            node.ActorPacketAsyncFailures.Enqueue(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    "terminal invoked twice"
                )
            );
            var continuedSend = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            node.OnActorPacket = _ => continuedSend.TrySetResult();
            var fourthTarget = RoutingId.From("target-actor-four");
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    SessionCommit(fourthSeal, fourthTarget, 6, 15, 404),
                    new ZLinkSessionRelocationAuthenticatedRoute(fourthTarget, 6, "entry", 15, 404)
                )
            );
            await continuedSend.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(
                "held relay failed",
                (await reportedError.Task.WaitAsync(TimeSpan.FromSeconds(2))).Message
            );
            var surfaced = Assert.Single(
                observer.Events.Where(flow =>
                    flow.Outcome == "failed" && flow.FlowId == errorFlowId
                )
            );
            Assert.Equal("stream", surfaced.Surface);
            Assert.Equal("handler_exception", surfaced.Reason);
            Assert.Equal("drop", surfaced.Action);
            Assert.Equal("InvalidOperationException", surfaced.ErrorType);
            Assert.Equal("held relay failed", surfaced.ErrorMessage);
            Assert.Empty(
                observer.Events.Where(flow =>
                    flow.Outcome == "dropped" && flow.FlowId == errorFlowId
                )
            );
            var invalidOperation = Assert.Single(
                observer.Events.Where(flow =>
                    flow.Outcome == "failed" && flow.FlowId == invalidOperationFlowId
                )
            );
            Assert.Equal("stream", invalidOperation.Surface);
            Assert.Equal("handler_exception", invalidOperation.Reason);
            Assert.Equal("ZLinkFrameworkException", invalidOperation.ErrorType);
            Assert.Equal("terminal invoked twice", invalidOperation.ErrorMessage);
            Assert.Empty(
                observer.Events.Where(flow =>
                    flow.Outcome == "dropped" && flow.FlowId == invalidOperationFlowId
                )
            );
            Assert.Single(node.ActorPacketAttempts);

            Assert.True(
                await runtime.WaitForSessionActorRouteAvailableAsync(
                    actorId,
                    bindingToken,
                    CancellationToken.None
                )
            );
            node.ActorPacketAttempts.Clear();
            runtime.Registration.DefaultRequestTimeout = TimeSpan.FromMilliseconds(100);
            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var fourthBinding)
            );
            var fifthSeal = SessionSeal(
                fourthBinding,
                new ZLinkServiceWireCodec.RelocationWireId(8, 5),
                fourthTarget,
                sourceNodeGeneration: 6,
                coordinatorLease: 404
            );
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                sourceBinding.MeshName,
                fifthSeal,
                CancellationToken.None
            );
            using var timedOutPayload = Message.From(sendBody);
            string timedOutFlowId;
            using (
                var timedOutFlow = ZLinkFlowContext.Enter(
                    null,
                    null,
                    captureEnabled: true,
                    ZLinkFlowOrigin.Inbound
                )
            )
            {
                timedOutFlowId = ZLinkFlowContext.Current!.Value.FlowId;
                await context.ActorCoordinator.RelayToActorAsync(
                    bound,
                    sendHeader with
                    {
                        Name = "held-timeout",
                    },
                    timedOutPayload,
                    static (_, _, _) => ValueTask.CompletedTask,
                    CancellationToken.None
                );
            }
            using var afterTimeoutPayload = Message.From(sendBody);
            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                sendHeader with
                {
                    Name = "held-after-timeout",
                },
                afterTimeoutPayload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );
            var admissionStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var admissionReleased = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            node.ActorPacketAsyncHandler = async cancellationToken =>
            {
                admissionStarted.TrySetResult();
                await admissionReleased.Task.WaitAsync(cancellationToken);
            };
            var afterTimeoutSend = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            node.OnActorPacket = _ =>
            {
                if (node.ActorPacketAttempts.Count == 2)
                    afterTimeoutSend.TrySetResult();
            };
            var fifthTarget = RoutingId.From("target-actor-five");
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    SessionCommit(fifthSeal, fifthTarget, 7, 16, 505),
                    new ZLinkSessionRelocationAuthenticatedRoute(fifthTarget, 7, "entry", 16, 505)
                )
            );
            await admissionStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await Task.Delay(TimeSpan.FromMilliseconds(3100));
            Assert.False(afterTimeoutSend.Task.IsCompleted);
            Assert.Empty(node.ActorPacketAttempts);
            Assert.Empty(
                observer.Events.Where(flow =>
                    flow.Outcome == "dropped" && flow.FlowId == timedOutFlowId
                )
            );
            admissionReleased.TrySetResult();
            await afterTimeoutSend.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(2, node.ActorPacketAttempts.Count);
            node.ActorPacketAsyncHandler = null;
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }

        static ZLinkServiceWireCodec.SessionRelocationSealRecord SessionSeal(
            ZLinkSessionBindingEntry binding,
            ZLinkServiceWireCodec.RelocationWireId relocationId,
            RoutingId sourceNode,
            ulong sourceNodeGeneration,
            ulong coordinatorLease
        ) =>
            new(
                relocationId,
                new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                    "coordinator",
                    coordinatorLease,
                    sourceNode,
                    sourceNodeGeneration,
                    $"store-{relocationId.High}-{relocationId.Low}"
                ),
                ZLinkRelocationRole.Source,
                new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                    new ZLinkServiceWireCodec.SessionActorIdentityRecord(
                        binding.ActorRef.ActorId,
                        binding.ObjectGeneration
                    ),
                    binding.Route.Ref.NodeRid,
                    binding.TargetNodeGeneration,
                    binding.AuthorityOwnerGeneration,
                    binding.OwnerLeaseGeneration
                ),
                new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                    binding.SessionOwnerNodeRid,
                    binding.SessionOwnerNodeGeneration,
                    binding.SessionOwnerId,
                    binding.SessionOwnerLeaseGeneration,
                    binding.ActorRef.SessionRid,
                    binding.BindingGeneration
                ),
                RoutingId.From("target"),
                3
            );

        static ZLinkServiceWireCodec.SessionRelocationRouteRecord SessionCommit(
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            RoutingId targetNode,
            ulong targetNodeGeneration,
            ulong targetAuthority,
            ulong targetOwnerLeaseGeneration
        ) =>
            new(
                seal.RelocationId,
                seal.Coordinator,
                ZLinkRelocationRole.Target,
                seal.Actor.Actor,
                seal.Session,
                ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                    seal.Actor.AuthorityOwnerGeneration,
                    targetAuthority,
                    targetNode,
                    targetNodeGeneration,
                    targetOwnerLeaseGeneration
                )
            );
    }

    // A relocation seal does not hold Actor-to-Session pushes. The current
    // binding alone admits the push for either Actor owner generation.
    [Theory]
    [InlineData(11UL)]
    [InlineData(99UL)]
    public async Task ActorBoundSessionOutboundSendDuringRelocationSealSubmitsImmediatelyAsync(
        ulong actorAuthorityOwnerGeneration
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var sessionRid = RoutingId.From("session-outbound-retained-async");
            var sourceNode = RoutingId.From("source-actor-node-outbound-async");
            var stream = new RetainedOutboundCapturingStream(sessionRid);
            var context = new ZLinkSessionContext(
                runtime,
                stream,
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            const string actorId = "actor-outbound-retained-async";
            const string bindingToken = "binding-outbound-retained-async";
            var bound = new ZLinkSessionActor(context, actorId, sessionRid, bindingToken);
            _ = runtime.BindSessionActor(
                actorId,
                context,
                bindingToken,
                bound,
                bindingGeneration: 6,
                route: ZLinkSessionBindingRoute.Create(
                    new ActorRef(actorId, 5, "entry", sourceNode),
                    "entry",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 11,
                    ownerLeaseGeneration: 17
                ),
                sessionOwnerNodeGeneration: 1,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 8
            );

            // The Actor-side owner authority generation is not an admission field.
            _ = runtime.BindActorSession(
                actorId,
                sessionNodeRid: node.RoutingId,
                sessionRid: sessionRid,
                bindingToken: bindingToken,
                bindingGeneration: 6,
                objectGeneration: 5,
                authorityOwnerGeneration: actorAuthorityOwnerGeneration,
                meshName: "entry",
                targetNodeGeneration: 2,
                ownerLeaseGeneration: 17,
                sessionOwnerNodeGeneration: 1,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 8
            );

            Assert.True(
                runtime.TryGetSessionActorBinding(actorId, bindingToken, out var sourceBinding)
            );
            var seal = new ZLinkServiceWireCodec.SessionRelocationSealRecord(
                new ZLinkServiceWireCodec.RelocationWireId(9, 1),
                new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                    "coordinator",
                    17,
                    sourceNode,
                    2,
                    "store-9-1"
                ),
                ZLinkRelocationRole.Source,
                new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                    new ZLinkServiceWireCodec.SessionActorIdentityRecord(
                        sourceBinding.ActorRef.ActorId,
                        sourceBinding.ObjectGeneration
                    ),
                    sourceBinding.Route.Ref.NodeRid,
                    sourceBinding.TargetNodeGeneration,
                    sourceBinding.AuthorityOwnerGeneration,
                    sourceBinding.OwnerLeaseGeneration
                ),
                new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                    sourceBinding.SessionOwnerNodeRid,
                    sourceBinding.SessionOwnerNodeGeneration,
                    sourceBinding.SessionOwnerId,
                    sourceBinding.SessionOwnerLeaseGeneration,
                    sourceBinding.ActorRef.SessionRid,
                    sourceBinding.BindingGeneration
                ),
                RoutingId.From("target"),
                3
            );
            _ = await runtime.SealCanonicalSessionActorRouteAsync(
                "entry",
                seal,
                CancellationToken.None
            );

            var sendBody = Encoding.UTF8.GetBytes("outbound-retained-body-async");
            var sendFrame = StreamActorFrame(sendBody);
            using var payload = Message.From(sendFrame);

            var submitResult = await runtime.SendActorBoundSessionIfCurrentAsync(
                actorId,
                bindingToken,
                new[] { payload },
                CancellationToken.None
            );

            Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, submitResult.Status);
            Assert.Single(stream.Writes);

            var targetNode = RoutingId.From("target-actor-node-outbound-async");
            var commit = new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
                seal.RelocationId,
                seal.Coordinator,
                ZLinkRelocationRole.Target,
                seal.Actor.Actor,
                seal.Session,
                ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                    seal.Actor.AuthorityOwnerGeneration,
                    99,
                    targetNode,
                    2,
                    101
                )
            );
            Assert.True(
                runtime.RouteCanonicalSessionActor(
                    commit,
                    new ZLinkSessionRelocationAuthenticatedRoute(targetNode, 2, "entry", 99, 101)
                )
            );

            Assert.Equal(sendBody, Assert.Single(stream.Writes));

            // The adjacent Immediate path has the same contract: a local
            // stream write refusal is Backpressured, not TargetNotFound.
            stream.AcceptWrites = false;
            using var refusedPayload = Message.From(sendFrame);
            var refusedResult = await runtime.SendActorBoundSessionIfCurrentAsync(
                actorId,
                bindingToken,
                new[] { refusedPayload },
                CancellationToken.None
            );
            Assert.Equal(ZLinkOneWaySubmitStatus.Backpressured, refusedResult.Status);
            Assert.Single(stream.Writes);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class RetainedOutboundCapturingStream(RoutingId routingId) : IZLinkStream
    {
        public string SessionId { get; } = routingId.ToHex();

        public RoutingId? RoutingId { get; } = routingId;

        public string? LocalAddr => null;

        public string? RemoteAddr => null;

        public List<byte[]> Writes { get; } = [];

        public bool AcceptWrites { get; set; } = true;

        public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None)
        {
            if (!AcceptWrites)
                return false;
            var frame = payload.Decode<byte[]>();
            Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out _, out var body));
            Writes.Add(body.ToArray());
            return true;
        }

        public ValueTask CloseAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task RetriedRemoteReplyAfterAckLossDeliversExactlyOnceToTheSession()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var sessionRid = RoutingId.From("reply-once-session");
            var socket = new CountingStreamSocket();
            var context = new ZLinkSessionContext(
                runtime,
                new ZLinkManagedStream(socket, sessionRid, runtime.Registration.Codecs),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            const string bindingToken = "reply-once-binding";
            var bound = new ZLinkSessionActor(context, actor.ActorId, sessionRid, bindingToken);
            _ = runtime.BindSessionActor(
                actor.ActorId,
                context,
                bindingToken,
                bound,
                bindingGeneration: 1,
                route: ZLinkSessionBindingRoute.Create(
                    new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                    "entry",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 4
                ),
                sessionOwnerNodeGeneration: 5,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            var capability = runtime.TrackRemoteSessionActorRequest(
                actor.ActorId,
                requestId: 907,
                bindingToken
            );
            var responder = RoutingId.From("reply-once-responder");
            var frame = StreamActorFrame([9, 0, 7]);

            await runtime.DeliverRemoteActorReplyAsync(
                actor.ActorId,
                requestId: 907,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                capability,
                sourceNodeRid: responder,
                responderNodeRid: responder,
                frame,
                CancellationToken.None
            );
            Assert.Equal(1, socket.SendCount);

            // The relay ACK to the target can be lost; the target retries the
            // exact reply. The session-side claim keeps the terminal indexed
            // so the retry cannot push a duplicate frame to the session.
            await runtime.DeliverRemoteActorReplyAsync(
                actor.ActorId,
                requestId: 907,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                capability,
                sourceNodeRid: responder,
                responderNodeRid: responder,
                frame,
                CancellationToken.None
            );
            Assert.Equal(1, socket.SendCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static byte[] StreamActorFrame(byte[] payload)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "actor.test",
            ZlinkStreamMetadata.Empty
        );
        return ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            payload
        );
    }

    [Fact]
    public async Task BoundSessionFrameWithoutFenceGetsTheMovingRetryTerminalAtCapture()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            state.Handoff.BeginCanonicalMaintenanceImport("capture-fence", []);
            state.Handoff.MarkAuthorityCommitted(
                "capture-fence",
                actor.Generation,
                actor.Generation
            );
            _ = state.Handoff.PrepareCanonicalMaintenanceReplay("capture-fence");

            var directReplies = new List<byte[]>();
            var frame = new ZLinkSpotActorFrame(
                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                actor,
                actor,
                RoutingId.From("fence-source-node"),
                RoutingId.From("fence-session"),
                911,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                new ZLinkBackendActorRouteContext(
                    new MeshOperationId(19, 911),
                    MessageFollowHopCount: 0,
                    TargetNodeGeneration: 2,
                    AuthorityOwnerGeneration: 3,
                    OwnerLeaseGeneration: 4,
                    ReplyRequestId: 911,
                    ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    ReplyCapability: "fence-reply",
                    DeadlineUnixMs: ulong.MaxValue,
                    IsBoundSessionRoute: true
                ),
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new ZlinkStreamRequestSeq(911),
                    "fence-request",
                    ZlinkStreamMetadata.Empty
                ),
                Message.From("fence-body"),
                sourceNodeGeneration: 0,
                requestSource: null,
                parts =>
                {
                    directReplies.Add(parts.Single().AsReadOnlySpan().ToArray());
                    return SubmitResult.Ok;
                }
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );

            // The bound-session frame lacks its request-source fence, so it
            // cannot be made durable while capture is sealed. The request was
            // never accepted: it stays on the pre-Captured deadline contract
            // and receives the observable moving retry terminal instead of an
            // escaping handoff rejection.
            await pipeline.DispatchAsync(
                new ZLinkSpotActorFrameBatch([frame]),
                CancellationToken.None
            );

            var reply = Assert.Single(directReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(reply);
            Assert.Equal("unavailable", decoded.Payload.Code);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("not-json")]
    public async Task Remote_Disconnect_Relay_Allocates_An_Operation_Fence(string terminalPayload)
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var sessionRid = RoutingId.From("disconnect-session");
            var context = new ZLinkSessionContext(
                runtime,
                new ZLinkManagedStream(
                    new RelayStreamSocket(),
                    sessionRid,
                    runtime.Registration.Codecs
                ),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var actorRef = new ZLinkSessionActor(
                context,
                actor.ActorId,
                sessionRid,
                "disconnect-binding"
            );
            _ = runtime.BindSessionActor(
                actor.ActorId,
                context,
                actorRef.BindingToken,
                actorRef,
                bindingGeneration: 7,
                route: ZLinkSessionBindingRoute.Create(
                    new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                    "entry",
                    targetNodeGeneration: 11,
                    authorityOwnerGeneration: 13,
                    ownerLeaseGeneration: 17
                ),
                sessionOwnerNodeGeneration: 19,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );

            Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));
            var submitted = new TaskCompletionSource<IReadOnlyList<byte[]>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            node.OnActorPacket = snapshot => submitted.TrySetResult(snapshot);
            var notification = runtime
                .NotifyActorDisconnectedAsync(binding, CancellationToken.None)
                .AsTask();
            var relay = ReadActorPacket(
                await submitted.Task,
                Pb.ServiceRecord.CommandOneofCase.ActorRequest
            );
            try
            {
                Assert.False(notification.IsCompleted);
            }
            finally
            {
                var header = ZLinkStreamProtocolDefaults.DecodeHeader(relay.Header);
                using var terminal = Message.From(
                    new ZLinkActorReply(
                        ZlinkStreamMessageKind.Response,
                        ZlinkStreamCodec.Raw,
                        Encoding.UTF8.GetBytes(terminalPayload),
                        ZlinkStreamHeaderFlags.None,
                        ZlinkStreamMetadata.Empty
                    ).ToFrame(header)
                );
                var complete = Assert.IsType<Func<byte[]?, Exception?, ValueTask>>(
                    node.ActorPacketTerminal
                );
                await complete(terminal.ToArray(), null);
                await notification;
            }
            Assert.NotEqual(default, relay.Record.OperationId);
            Assert.Equal(actor.ActorId, relay.Record.TargetActor.ActorId);
            Assert.Equal(actor.NodeRid, node.LastActorPacketTarget);
            Assert.True(
                ZLinkActorBoundSessionRelay.TryDecodeSessionDisconnected(
                    relay.Body,
                    out var sessionOwnerRid,
                    out var sessionOwnerGeneration,
                    out var bindingGeneration
                )
            );
            Assert.Equal(node.RoutingId, sessionOwnerRid);
            Assert.Equal(19UL, sessionOwnerGeneration);
            Assert.Equal(7UL, bindingGeneration);
            Assert.Equal(11UL, relay.Record.TargetNodeGeneration);
            Assert.Equal(13UL, relay.Record.AuthorityOwnerGeneration);
            Assert.Equal(17UL, relay.Record.OwnerLeaseGeneration);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(40)]
    [InlineData(120)]
    public async Task Session_bind_uses_entry_budget_after_authority_read(int lookupMilliseconds)
    {
        var time = new ManualTimeProvider();
        AdvancingActorReadStore? store = null;
        var attempts = 0;
        TimeSpan? submittedTimeout = null;
        var node = new CapturingSpotNode
        {
            CanonicalBindHandler = (request, timeout, _) =>
            {
                attempts++;
                submittedTimeout = timeout;
                var active = request.Binding.Case1;
                return ValueTask.FromResult<Pb.RequestSpecificTail.Types.Case3?>(
                    new()
                    {
                        BindingGeneration = active.BindingGeneration,
                        AuthorityOwnerGeneration = request.Actor.ExpectedAuthorityOwnerGeneration,
                    }
                );
            },
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            defaultRequestTimeout: TimeSpan.FromMilliseconds(120),
            joinTimeProvider: time,
            locationStoreWrapper: inner => store = new AdvancingActorReadStore(inner, time)
        );
        try
        {
            store!.AdvanceOnRead = TimeSpan.FromMilliseconds(lookupMilliseconds);
            var context = new ZLinkSessionContext(
                runtime,
                new RetainedOutboundCapturingStream(RoutingId.From("session-bind-budget")),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var binding = context.ActorCoordinator.BindActorAsync(
                context,
                new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                CancellationToken.None
            );
            if (lookupMilliseconds == 120)
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await binding
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
                Assert.Equal(0, attempts);
            }
            else
            {
                await binding;
                Assert.Equal(1, attempts);
                Assert.Equal(TimeSpan.FromMilliseconds(80), submittedTimeout);
            }
            Assert.Equal(1, store.AdvancedReadCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, true)]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, false)]
    public async Task Bind_Admission_Failure_Propagates_Without_Resubmission(
        ZLinkFrameworkErrorKind kind,
        bool retryable
    )
    {
        var failure = new ZLinkFrameworkException(
            kind,
            "Bind admission rejected.",
            retryable ? ZLinkRetryAdvice.RetryAfterBackoff : ZLinkRetryAdvice.DoNotRetry
        );
        var attempts = 0;
        var node = new CapturingSpotNode
        {
            CanonicalBindHandler = (_, _, _) =>
            {
                attempts++;
                return ValueTask.FromException<Pb.RequestSpecificTail.Types.Case3?>(failure);
            },
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            defaultRequestTimeout: TimeSpan.FromMilliseconds(120)
        );
        try
        {
            var sessionRid = RoutingId.From("session-bind-admission");
            var context = new ZLinkSessionContext(
                runtime,
                new RetainedOutboundCapturingStream(sessionRid),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await context.ActorCoordinator.BindActorAsync(
                    context,
                    new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                    CancellationToken.None
                )
            );
            Assert.Same(failure, error);
            Assert.Equal(1, attempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollower_ObservesRelayAdmissionFailureWithoutResubmission()
    {
        var submitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var admission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replies = new List<byte[]>();
        var node = new CapturingSpotNode
        {
            OnActorPacket = _ => submitted.TrySetResult(),
            ActorPacketAsyncHandler = async cancellationToken =>
            {
                submitted.TrySetResult();
                await admission.Task.WaitAsync(cancellationToken);
            },
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            using var frame = CreateRelocationRequestFrame(
                actor,
                RoutingId.From("request-source"),
                requestId: 712,
                parts =>
                {
                    replies.Add(Assert.Single(parts).ToArray());
                    return SubmitResult.Ok;
                }
            );
            ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(runtime, "entry", frame);
            var lease = new ZLinkActorMessageFollowLease(
                TimeProvider.System,
                TimeSpan.FromSeconds(5)
            );
            var route = new ZLinkActorMessageFollowRoute(
                actor,
                new ZLinkBackendActorRef(
                    RoutingId.From("remote-owner"),
                    actor.ActorId,
                    actor.Generation
                ),
                "entry",
                SourceNodeGeneration: 13,
                TargetNodeGeneration: 23,
                SourceAuthorityOwnerGeneration: 17,
                TargetAuthorityOwnerGeneration: 27,
                SourceOwnerLeaseGeneration: 19,
                TargetOwnerLeaseGeneration: 29,
                Lease: lease
            );
            var completion = runtime.ActorMessageFollower.EnqueueTracked(
                route,
                frame.SourceNodeRid,
                frame.SourceSessionRid,
                frame.RequestId,
                frame.Flags,
                frame.RouteContext,
                frame.Header,
                frame.Body,
                frame.SourceNodeGeneration,
                frame.RequestSource,
                frame.DirectReply
            );

            await submitted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(completion.IsCompleted);
            admission.TrySetException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            );
            Assert.False(await completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, node.ActorPacketAsyncCalls);
            Assert.Empty(node.ActorPacketAttempts);
            var reply = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(replies));
            Assert.Equal("unavailable", reply.Payload.Code);
        }
        finally
        {
            admission.TrySetCanceled();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollower_SubmitFailureCompletesWithoutResubmission()
    {
        var node = new CapturingSpotNode();
        node.ForwardResults.Enqueue(true);
        node.ForwardResults.Enqueue(false);
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var follower = new ZLinkActorMessageFollower(runtime);
            using var body = Message.From(Encoding.UTF8.GetBytes("body"));
            var source = new ZLinkBackendActorRef(
                RoutingId.From("source-node"),
                "actor-forward",
                1
            );
            // The runtime's own node rid keeps this on the backend forward
            // path (a remote target now takes the actor-frame relay plane).
            var target = new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-forward", 2);
            var messageFollowLease = new ZLinkActorMessageFollowLease(
                TimeProvider.System,
                TimeSpan.FromSeconds(5)
            );
            var messageFollowRoute = new ZLinkActorMessageFollowRoute(
                source,
                target,
                "entry",
                SourceNodeGeneration: 1,
                TargetNodeGeneration: 1,
                SourceAuthorityOwnerGeneration: 3,
                TargetAuthorityOwnerGeneration: 4,
                SourceOwnerLeaseGeneration: 5,
                TargetOwnerLeaseGeneration: 6,
                Lease: messageFollowLease
            );

            var disposedBody = Message.From(Encoding.UTF8.GetBytes("disposed"));
            disposedBody.Dispose();
            Assert.Throws<ObjectDisposedException>(() =>
                follower.Enqueue(
                    messageFollowRoute,
                    RoutingId.From("entry-node"),
                    RoutingId.From("session-1"),
                    6,
                    0,
                    default,
                    CreateHeader("forward-disposed"),
                    disposedBody
                )
            );

            var completion = follower.EnqueueTracked(
                messageFollowRoute,
                RoutingId.From("entry-node"),
                RoutingId.From("session-1"),
                7,
                0,
                default,
                CreateHeader("forward"),
                body
            );

            Assert.False(await completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(2, node.MessageFollowParts.Count);
            Assert.True(node.MessageFollowParts[0].HasMore);
            Assert.False(node.MessageFollowParts[1].HasMore);

            using var nextBody = Message.From(Encoding.UTF8.GetBytes("next"));
            var nextLease = new ZLinkActorMessageFollowLease(
                TimeProvider.System,
                TimeSpan.FromSeconds(5)
            );
            var nextMessageFollowRoute = messageFollowRoute with { Lease = nextLease };
            var nextCompletion = follower.EnqueueTracked(
                nextMessageFollowRoute,
                RoutingId.From("entry-node"),
                RoutingId.From("session-1"),
                9,
                0,
                default,
                CreateHeader("forward-next"),
                nextBody
            );
            Assert.True(await nextCompletion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(4, node.MessageFollowParts.Count);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollower_RetainsPayloadsBeyondOrdinaryExecutionLimits()
    {
        var node = new CapturingSpotNode();
        var forwardStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseForward = new ManualResetEventSlim(false);
        node.BeforeForwardActorBoundSessionPart = () =>
        {
            forwardStarted.TrySetResult();
            releaseForward.Wait();
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var follower = new ZLinkActorMessageFollower(runtime);
            using var body = Message.From(new byte[4096]);
            var lease = new ZLinkActorMessageFollowLease(
                TimeProvider.System,
                TimeSpan.FromMinutes(1)
            );
            var route = new ZLinkActorMessageFollowRoute(
                new ZLinkBackendActorRef(RoutingId.From("source-node"), "actor-follow-no-cap", 1),
                new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-follow-no-cap", 2),
                "entry",
                SourceNodeGeneration: 1,
                TargetNodeGeneration: 1,
                SourceAuthorityOwnerGeneration: 3,
                TargetAuthorityOwnerGeneration: 4,
                SourceOwnerLeaseGeneration: 5,
                TargetOwnerLeaseGeneration: 6,
                Lease: lease
            );
            const int messageCount = 4097;
            var completions = new Task<bool>[messageCount];
            completions[0] = follower.EnqueueTracked(
                route,
                RoutingId.From("entry-node"),
                RoutingId.From("source-session"),
                1,
                0,
                default,
                CreateHeader("follow-no-cap"),
                body
            );
            await forwardStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            for (var index = 1; index < completions.Length; index++)
            {
                completions[index] = follower.EnqueueTracked(
                    route,
                    RoutingId.From("entry-node"),
                    RoutingId.From("source-session"),
                    checked((ulong)index + 1),
                    0,
                    default,
                    CreateHeader("follow-no-cap"),
                    body
                );
            }

            releaseForward.Set();
            var submitted = await Task.WhenAll(completions).WaitAsync(TimeSpan.FromSeconds(30));
            Assert.All(submitted, Assert.True);
            Assert.True((long)messageCount * body.Size > 16L * 1024 * 1024);
            lease.Cancel();
        }
        finally
        {
            releaseForward.Set();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LogicalMulticast_Worker_Retains_Runtime_After_Public_Terminal()
    {
        var node = new CapturingSpotNode();
        var disposeStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        node.DisposeHandler = () =>
        {
            disposeStarted.TrySetResult();
            return ValueTask.CompletedTask;
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        using var publishRelease = new ManualResetEventSlim(false);
        var publishStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var callerOperation = runtime.EnterOperation();
        var workerOperation = runtime.RetainOperationForBackgroundWork();

        var terminal = ZLinkLogicalMulticastSubmitter
            .SubmitAsync(
                runtime.WorkerPool,
                () =>
                {
                    publishStarted.TrySetResult();
                    publishRelease.Wait();
                },
                CancellationToken.None,
                CancellationToken.None,
                workerOperation.Dispose,
                new ThrowingRuntimeErrorSink()
            )
            .AsTask();

        await publishStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(SubmitResult.Ok, await terminal.WaitAsync(TimeSpan.FromSeconds(5)));
        callerOperation.Dispose();

        Task stop;
        using (ExecutionContext.SuppressFlow())
            stop = Task.Run(async () => await runtime.StopAsync(CancellationToken.None));
        await Task.Delay(25);
        Assert.False(disposeStarted.Task.IsCompleted);

        publishRelease.Set();
        await disposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await stop.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RuntimeStart_WaitsUntilThePreviousStopFinishesDisposal()
    {
        var node = new CapturingSpotNode();
        var disposeStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDispose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        node.DisposeHandler = async () =>
        {
            disposeStarted.TrySetResult();
            await releaseDispose.Task;
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node);

        using (runtime.EnterOperation())
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                runtime.StopAsync(CancellationToken.None).AsTask()
            );
        Assert.True(runtime.IsStarted);

        using var inFlightOperation = runtime.EnterOperation();
        Task stop;
        using (ExecutionContext.SuppressFlow())
            stop = Task.Run(async () => await runtime.StopAsync(CancellationToken.None));
        await Task.Delay(25);
        Assert.False(disposeStarted.Task.IsCompleted);
        inFlightOperation.Dispose();
        await disposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(runtime.IsStarted);
        Assert.Null(runtime.Context);
        var refusal = Assert.Throws<ZLinkFrameworkException>(() =>
            runtime.GetSpotMonitoringSnapshot("entry")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, refusal.Kind);
        var restart = runtime.StartAsync(CancellationToken.None).AsTask();
        await Task.Delay(25);
        Assert.False(restart.IsCompleted);

        releaseDispose.TrySetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(5));
        await restart.WaitAsync(TimeSpan.FromSeconds(5));
        node.DisposeHandler = null;
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Relocation_operation_zero_waiter_completes_while_admission_remains_open()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            using var operation = runtime.EnterOperation();
            var zero = runtime.WaitForAcceptedOperationsForDrainAsync();

            Assert.False(zero.IsCompleted);
            operation.Dispose();
            await zero.WaitAsync(TimeSpan.FromSeconds(5));

            using (runtime.EnterOperation()) { }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task OwnerLeaseAdmission_BlocksAndResumesObjectTimerFactoryAndRelocationPaths()
    {
        var time = new ManualTimeProvider();
        ZLinkLocationRuntime? locations = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(EmptyUserSpot),
            locationTimeProvider: time,
            locationRuntimeCapture: value => locations = value
        );
        try
        {
            var locationRuntime = Assert.IsType<ZLinkLocationRuntime>(locations);
            time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));

            var objectMessage = runtime.TryEnterInboundOperation(
                countAsRequest: true,
                ownsObjectWork: true
            );
            var objectTimer = runtime.TryEnterInboundOperation(
                countAsRequest: false,
                ownsObjectWork: true
            );
            Assert.False(objectMessage.Accepted);
            Assert.False(objectTimer.Accepted);
            var createClosed = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreateAsync<EmptyUserSpot>("lease-gated-factory")
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, createClosed.Kind);
            var operationClosed = Assert.Throws<ZLinkFrameworkException>(() =>
                runtime.EnterOperation()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, operationClosed.Kind);

            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());

            objectMessage = runtime.TryEnterInboundOperation(
                countAsRequest: true,
                ownsObjectWork: true
            );
            objectTimer = runtime.TryEnterInboundOperation(
                countAsRequest: false,
                ownsObjectWork: true
            );
            Assert.True(objectMessage.Accepted);
            Assert.True(objectTimer.Accepted);
            objectMessage.Lease.Dispose();
            objectTimer.Lease.Dispose();
            var created = await runtime.GetOrCreateAsync<EmptyUserSpot>("lease-gated-factory");
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);

            var operation = runtime.EnterOperation();
            try
            {
                Assert.True(runtime.DrainAdmission.TryBeginRelocationAdmission(out _));
                var fence = await runtime.TryCommitRelocationAdmissionFenceAsync(
                    runtime.DrainAdmission.SnapshotActorAdmissions(),
                    new ZLinkActorHandoffDrainSnapshot(0, true),
                    CancellationToken.None
                );
                Assert.NotNull(fence);
                operation.Dispose();
                Assert.True(runtime.TryReopenRetireAdmissionsAfterRollback(fence.Value));
            }
            finally
            {
                operation.Dispose();
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OwnerLeaseAdmission_NodeAndChannelHandlersBypassExpiredOwnerButNotShutdown(
        bool countAsRequest
    )
    {
        var time = new ManualTimeProvider();
        ZLinkLocationRuntime? locations = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            locationTimeProvider: time,
            locationRuntimeCapture: value => locations = value
        );
        try
        {
            time.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
            Assert.False(Assert.IsType<ZLinkLocationRuntime>(locations).IsOwnerAdmissionOpen);
            var closed = Assert.Throws<ZLinkFrameworkException>(() =>
                runtime.EnterOperation(countAsRequest)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);

            // Node and Channel handlers share this non-object admission path.
            // Spot and Actor work keeps the owner fence (Location runtime §5).
            var handlerReadsBefore = time.TimestampReadCount;
            for (var index = 0; index < 1024; index++)
            {
                var handler = runtime.TryEnterInboundOperation(
                    countAsRequest,
                    ownsObjectWork: false
                );
                Assert.True(handler.Accepted);
                handler.Lease.Dispose();
            }
            Assert.Equal(0, time.TimestampReadCount - handlerReadsBefore);

            var objectReadsBefore = time.TimestampReadCount;
            for (var index = 0; index < 1024; index++)
            {
                var objectWork = runtime.TryEnterInboundOperation(
                    countAsRequest,
                    ownsObjectWork: true
                );
                Assert.False(objectWork.Accepted);
            }
            Assert.Equal(1024, time.TimestampReadCount - objectReadsBefore);

            runtime.DrainAdmission.ClaimShutdown();
            Assert.False(
                runtime.TryEnterInboundOperation(countAsRequest, ownsObjectWork: false).Accepted
            );
            Assert.False(
                runtime.TryEnterInboundOperation(countAsRequest, ownsObjectWork: true).Accepted
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Relocation_fence_rejects_stale_actor_baseline_and_reopens_by_owner()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var actorBaseline = runtime.DrainAdmission.SnapshotActorAdmissions();
            var handoffBaseline = new ZLinkActorHandoffDrainSnapshot(0, true);
            Assert.True(runtime.DrainAdmission.TryEnterActorAdmission(out var activeAdmission));
            Assert.True(runtime.DrainAdmission.TryBeginRelocationAdmission(out _));

            var stale = await runtime
                .TryCommitRelocationAdmissionFenceAsync(
                    actorBaseline,
                    handoffBaseline,
                    CancellationToken.None
                )
                .AsTask();

            Assert.Null(stale);
            activeAdmission.Dispose();

            var fence = await runtime.TryCommitRelocationAdmissionFenceAsync(
                runtime.DrainAdmission.SnapshotActorAdmissions(),
                handoffBaseline,
                CancellationToken.None
            );

            Assert.NotNull(fence);
            var refusal = Assert.Throws<ZLinkFrameworkException>(() => runtime.EnterOperation());
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, refusal.Kind);
            var firstFence = fence.Value;
            Assert.True(runtime.TryReopenRetireAdmissionsAfterRollback(firstFence));

            Assert.True(runtime.DrainAdmission.TryBeginRelocationAdmission(out _));
            var nextFence = await runtime.TryCommitRelocationAdmissionFenceAsync(
                runtime.DrainAdmission.SnapshotActorAdmissions(),
                handoffBaseline,
                CancellationToken.None
            );

            Assert.NotNull(nextFence);
            Assert.False(runtime.TryReopenRetireAdmissionsAfterRollback(firstFence));
            Assert.True(runtime.TryReopenRetireAdmissionsAfterRollback(nextFence.Value));
            using (runtime.EnterOperation()) { }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Relocation_fence_commits_while_accepted_operation_is_active()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var operation = runtime.EnterOperation();
            try
            {
                Assert.True(runtime.DrainAdmission.TryBeginRelocationAdmission(out _));
                var fence = await runtime
                    .TryCommitRelocationAdmissionFenceAsync(
                        runtime.DrainAdmission.SnapshotActorAdmissions(),
                        new ZLinkActorHandoffDrainSnapshot(0, true),
                        CancellationToken.None
                    )
                    .AsTask();

                Assert.NotNull(fence);
                Assert.False(runtime.IsAcceptingApplicationWork);

                operation.Dispose();
                Assert.True(runtime.TryReopenRetireAdmissionsAfterRollback(fence.Value));
            }
            finally
            {
                operation.Dispose();
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(0, 1, true, 0)]
    [InlineData(1, 0, true, 1)]
    [InlineData(2, 2, false, 0)]
    [InlineData(0, 1, true, 0, true)]
    [InlineData(2, 2, false, 0, false, true)]
    public async Task Spot_retire_scheduler_reconciles_uncertain_stage_boundary(
        int publishModeValue,
        int expectedKnowledgeValue,
        bool expectedSourceTerminalized,
        int expectedAbortCalls,
        bool stageReturnsWithoutCutover = false,
        bool holdAcceptedWorkBeforeFreeze = false
    )
    {
        var publishMode = (SchedulerProbePublishMode)publishModeValue;
        var expectedKnowledge = (ZLinkRelocationCommitKnowledge)expectedKnowledgeValue;
        IZLinkLocationRepository? authorityStore = null;
        var target = new SchedulerProbeTarget(
            () =>
                authorityStore
                ?? throw new InvalidOperationException(
                    "The scheduler probe authority store is not initialized."
                ),
            publishMode,
            stageReturnsWithoutCutover
        );
        var interruptionSamples = new ConcurrentQueue<double>();
        using var metrics = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "zlink.relocation.interruption")
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        metrics.SetMeasurementEventCallback<double>(
            (_, value, _, _) => interruptionSamples.Enqueue(value)
        );
        metrics.Start();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            userSpotType: typeof(EmptyUserSpot),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(250),
            joinTimeProvider: new ControllableTimeProvider(),
            retireTarget: target
        );
        authorityStore = RequireLocationStore(runtime);
        try
        {
            await runtime.GetOrCreateAsync<EmptyUserSpot>("scheduler-probe");
            runtime.Registration.SpotNodes["entry"].SpotRelocations[
                typeof(EmptyUserSpot).FullName!
            ] = new ZLinkObjectRelocationRegistration(
                typeof(EmptyUserSpot),
                new ZLinkObjectPlacementOptions(),
                PolicyKind: 1,
                AdapterType: null,
                AdapterInvoker: null
            );
            Assert.Single(runtime.GetSpotNodeRuntime("entry").Spots);
            var activation = runtime.GetSpotNodeRuntime("entry").Spots.Single();
            if (holdAcceptedWorkBeforeFreeze)
            {
                target.BeforeFreezeBoundary = () =>
                    Assert.Equal(
                        ZLinkAcceptedWorkAdmission.Accepted,
                        activation._serial.QueueAccepted(
                            ReadOnlyMemory<byte>.Empty,
                            static (_, _) => ValueTask.CompletedTask,
                            static () => { },
                            out _
                        )
                    );
            }
            Assert.Equal(
                ZLinkUserSpotExecutionMode.SpotWide,
                runtime.GetSpotNodeRuntime("entry").Spots.Single().ExecutionMode
            );
            var descriptor = (
                await authorityStore!.ListMeshNodesAsync("entry", default, CancellationToken.None)
            ).Items.Single(item => item.Rid == RoutingId.From("entry-node"));
            var selection = new ZLinkRelocationTargetSelection(
                ZLinkFrameworkRelocationMode.PlannedMaintenance,
                descriptor.ApplicationVersion
            );
            var result = await runtime
                .GetSpotNodeRuntime("entry")
                .Catalog.TryRelocateForRetireAsync(
                    selection,
                    ZLinkSpotRelocationPhase.Aggregates,
                    CancellationToken.None
                );

            // Host relocation 05-host-relocation-flow.ko.md:708,713-715: a confirmed target commit is Completed.
            var targetCommitConfirmed =
                expectedKnowledge == ZLinkRelocationCommitKnowledge.Committed;
            Assert.Equal(targetCommitConfirmed, result.Completed);
            Assert.Equal(expectedKnowledge, result.CommitKnowledge);
            Assert.Equal(expectedSourceTerminalized, result.SourceTerminalized);
            Assert.Equal(
                targetCommitConfirmed ? null : ZLinkFrameworkRelocationReason.RelocationFailed,
                result.TerminalReason
            );
            if (expectedKnowledge == ZLinkRelocationCommitKnowledge.Committed)
            {
                Assert.Empty(runtime.GetSpotNodeRuntime("entry").Spots);
            }
            Assert.Equal(
                expectedKnowledge == ZLinkRelocationCommitKnowledge.Committed ? 1UL : 0UL,
                result.CommittedUnitCount
            );
            Assert.Equal(1, target.StageCalls);
            Assert.Equal(1, target.PublishCalls);
            Assert.Equal(expectedAbortCalls, target.AbortCalls);
            Assert.Empty(interruptionSamples);
            if (holdAcceptedWorkBeforeFreeze)
                Assert.Null(activation._serial.ApplicationDrainedForHostShutdown);
        }
        finally
        {
            if (publishMode == SchedulerProbePublishMode.Unknown)
                await runtime.ForceStopAsync(CancellationToken.None);
            else
                await runtime.StopAsync(CancellationToken.None);
            if (expectedKnowledge == ZLinkRelocationCommitKnowledge.Committed)
                Assert.Equal(1, Assert.Single(node.CreatedSpots).DisposeCount);
        }
    }

    [Fact]
    public async Task RuntimeStop_AllowsAnAdmittedOperationToScheduleGenerationOwnedCleanup()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        using var operation = runtime.EnterOperation();
        Task stop;
        using (ExecutionContext.SuppressFlow())
            stop = Task.Run(async () => await runtime.StopAsync(CancellationToken.None));

        Assert.True(SpinWait.SpinUntil(() => !runtime.IsStarted, TimeSpan.FromSeconds(5)));
        var cleanupRan = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            runtime.TryRunDetached(
                "generation-cleanup",
                _ =>
                {
                    cleanupRan.TrySetResult();
                    return ValueTask.CompletedTask;
                }
            )
        );

        await cleanupRan.Task.WaitAsync(TimeSpan.FromSeconds(5));
        operation.Dispose();
        await stop.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RuntimeForceStop_Fences_Old_Ambient_Operation_Across_Restart()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        var oldOperation = runtime.EnterOperation();
        try
        {
            Task forceStop;
            using (ExecutionContext.SuppressFlow())
                forceStop = Task.Run(async () =>
                    await runtime.ForceStopAsync(CancellationToken.None)
                );
            await forceStop.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Throws<InvalidOperationException>(() => runtime.EnterOperation());

            await runtime.StartAsync(CancellationToken.None);
            Assert.Throws<InvalidOperationException>(() => runtime.EnterOperation());
        }
        finally
        {
            oldOperation.Dispose();
        }

        using (runtime.EnterOperation()) { }
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Detached_Generation_Failure_Remains_With_Origin_After_Restart()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        Exception? originFailure = null;
        Exception? successorFailure = null;
        var origin = runtime.ErrorSink;
        origin.UnhandledCallbackException += exception => originFailure = exception;
        var reporter = origin.CaptureGenerationReporter();

        await runtime.ForceStopAsync(CancellationToken.None);
        await runtime.StartAsync(CancellationToken.None);
        runtime.ErrorSink.UnhandledCallbackException += exception => successorFailure = exception;
        var failure = new InvalidOperationException("origin generation detached cleanup failed");

        reporter(failure);

        Assert.Same(failure, originFailure);
        Assert.Null(successorFailure);
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Drain_Remainder_Request_Count_Excludes_Non_Request_Operations()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            using (runtime.EnterOperation())
            using (runtime.EnterOperation(countAsRequest: true))
            {
                var remainder = runtime.GetDrainRemainderCounts();

                Assert.Equal(1, remainder.Requests);
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EnterOperation_Nested_Lease_Does_Not_Allocate()
    {
        var (runtime, _) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var allocated = await Task.Run(() =>
            {
                using var outer = runtime.EnterOperation();
                using (runtime.EnterOperation()) { }

                return PerCallAllocation.MinWindow(
                    () =>
                    {
                        using var nested = runtime.EnterOperation();
                    },
                    100_000
                );
            });

            Assert.Equal(0, allocated);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RuntimeStop_RejectsOwnedStopBeforeWaitingForAnExternalStopGate()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        using var operation = runtime.EnterOperation();
        Task externalStop;
        using (ExecutionContext.SuppressFlow())
            externalStop = Task.Run(async () => await runtime.StopAsync(CancellationToken.None));

        Assert.True(SpinWait.SpinUntil(() => !runtime.IsStarted, TimeSpan.FromSeconds(5)));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.StopAsync(CancellationToken.None).AsTask()
        );

        operation.Dispose();
        await externalStop.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RuntimeRestart_DoesNotReuseActorStateFromTheStoppedGeneration()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        var previous = runtime.GetOrCreateActorState("generation-actor");

        await runtime.StopAsync(CancellationToken.None);
        Assert.True(previous.ContextInvalidated);
        await runtime.StartAsync(CancellationToken.None);

        var current = runtime.GetOrCreateActorState("generation-actor");
        Assert.NotSame(previous, current);
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task EntrySpotDispatch_RejectedOwnedPayloadsAreDisposed()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        var spot = new CapturingSpot();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await runner.StopAsync();
        var pump = new ZLinkEntrySpotDispatchPump(runtime, activation: null, runner, "entry");
        pump.Attach(spot);

        var actorParts = CreateActorRequestParts(
            actorRef,
            "request",
            "discard",
            requestId: 99,
            flags: 1
        );
        var actorBody = actorParts[1].Message;
        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: actorParts
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(actorBody),
                TimeSpan.FromSeconds(5)
            )
        );
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task EntrySpotActorIngress_UsesTerminalDispatchInsteadOfFrameworkByteRejection()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        var spot = new CapturingSpot();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(
            runtime,
            activation: null,
            runner,
            "entry"
        );
        pump.Attach(spot);
        var parts = CreateActorRequestParts(
            actorRef,
            "request",
            "payload",
            requestId: 42,
            flags: 1
        );
        var body = parts[1].Message;

        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: parts
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(body),
                TimeSpan.FromSeconds(5)
            )
        );
        Assert.True(
            SpinWait.SpinUntil(() => node.NoBindReplies.Count == 1, TimeSpan.FromSeconds(5))
        );
        var decoded = DecodeReplyFrame<ZLinkStreamWireError>(
            Assert.Single(Assert.Single(node.NoBindReplies).Parts)
        );
        Assert.Equal("not_found", decoded.Payload.Code);
        await runner.StopAsync();
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task EntrySpotActorLane_PreservesCoreOwnerUntilTerminalAndSiblingProgress()
    {
        var probe = new DispatchProbe();
        var node = new CapturingSpotNode();
        var (runtime, actorA) = await CreateStartedRuntimeAsync(node, dispatchProbe: probe);
        var spot = new CapturingSpot();
        var actorB = new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-b", 1);
        RegisterProbeActor(runtime, actorA);
        RegisterProbeActor(runtime, actorB);
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(
            runtime,
            activation: null,
            runner,
            "entry"
        );
        pump.Attach(spot);

        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: CreateActorRequestParts(
                        actorA,
                        "first",
                        "first",
                        requestId: 0,
                        flags: 0,
                        kind: ZlinkStreamMessageKind.Send
                    )
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var overflowParts = CreateActorRequestParts(
            actorA,
            "second",
            "second",
            requestId: 0,
            flags: 0,
            kind: ZlinkStreamMessageKind.Send
        );
        var overflowBody = overflowParts[1].Message;
        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: overflowParts
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(MessageTestAssertions.IsDisposed(overflowBody));
        Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: CreateActorRequestParts(
                        actorB,
                        "first",
                        "first",
                        requestId: 0,
                        flags: 0,
                        kind: ZlinkStreamMessageKind.Send
                    )
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        await probe.ActorBStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        probe.ReleaseActorAFirst.TrySetResult();
        await probe.ActorASecondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(
            SpinWait.SpinUntil(
                () => MessageTestAssertions.IsDisposed(overflowBody),
                TimeSpan.FromSeconds(5)
            )
        );
        await runner.StopAsync();
        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task EntrySpotActorDispatch_ConsecutiveBatches_PreserveAcceptedFrameOrderAcrossAwait()
    {
        var probe = new DispatchProbe();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            dispatchProbe: probe
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-a", 1);
        RegisterProbeActor(runtime, actor);
        var spot = new CapturingSpot();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(
            runtime,
            activation: null,
            runner,
            "entry"
        );
        pump.Attach(spot);
        var firstBatch = new[] { "first", "second" }
            .SelectMany(value =>
                CreateActorRequestParts(
                    actor,
                    "first",
                    value,
                    0,
                    0,
                    kind: ZlinkStreamMessageKind.Send
                )
            )
            .ToArray();
        var secondBatch = CreateActorRequestParts(
            actor,
            "first",
            "third",
            0,
            0,
            kind: ZlinkStreamMessageKind.Send
        );
        try
        {
            await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: firstBatch
                )
            );
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    ZLinkBackendSpotDispatchEvent.ActorReadable,
                    ActorParts: secondBatch
                )
            );
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);
            probe.ReleaseActorAFirst.TrySetResult();
            await probe.ActorASecondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(
                SpinWait.SpinUntil(
                    () => MessageTestAssertions.IsDisposed(secondBatch[1].Message),
                    TimeSpan.FromSeconds(5)
                )
            );
            Assert.Equal(
                new[]
                {
                    "actor-a:first:start",
                    "actor-a:first:end",
                    "actor-a:second:start",
                    "actor-a:third:start",
                },
                probe.Events.ToArray()
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await pump.DisposeAsync();
            await runner.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorLane_ConsecutiveBatches_KeepAcceptanceOrderAcrossHandlerAwait()
    {
        var probe = new DispatchProbe();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node, dispatchProbe: probe);
        var actor = new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-a", 1);
        RegisterProbeActor(runtime, actor);
        var spot = new CapturingSpot();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(
            runtime,
            activation: null,
            runner,
            "entry"
        );
        pump.Attach(spot);
        var firstBatch = Parts("first", "first").Concat(Parts("second", "second")).ToArray();
        var secondBatch = Parts("second", "third").Concat(Parts("second", "fourth")).ToArray();
        var bodies = firstBatch
            .Concat(secondBatch)
            .Where(part => !part.More)
            .Select(part => part.Message)
            .ToArray();
        try
        {
            await Submit(firstBatch);
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Submit(secondBatch);
            Assert.Equal(new[] { "actor-a:first:start" }, probe.Events.ToArray());
            probe.ReleaseActorAFirst.TrySetResult();
            Assert.True(
                SpinWait.SpinUntil(
                    () => bodies.All(MessageTestAssertions.IsDisposed),
                    TimeSpan.FromSeconds(5)
                )
            );
            Assert.Equal(
                new[]
                {
                    "actor-a:first:start",
                    "actor-a:first:end",
                    "actor-a:second:start",
                    "actor-a:third:start",
                    "actor-a:fourth:start",
                },
                probe.Events.ToArray()
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await pump.DisposeAsync();
            await runner.StopAsync();
            await runtime.StopAsync(CancellationToken.None);
        }

        IReadOnlyList<ZLinkBackendActorPart> Parts(string packet, string value) =>
            CreateActorRequestParts(
                actor,
                packet,
                value,
                requestId: 0,
                flags: 0,
                kind: ZlinkStreamMessageKind.Send
            );

        Task Submit(IReadOnlyList<ZLinkBackendActorPart> parts) =>
            spot.RaiseDispatch(
                    new ZLinkBackendSpotDispatchInfo(
                        ZLinkApplicationJobOrigin.Remote,
                        ZLinkBackendSpotDispatchEvent.ActorReadable,
                        ActorParts: parts
                    )
                )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task EntrySpotActorDispatch_ConcurrentActors_StartsOutsideEntrySpotSerialLine_AndKeepsSameActorOrdering()
    {
        var probe = new DispatchProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<ProbeActorSendHandler>()
            .BuildServiceProvider();
        var activation = CreateActivation(services);
        await using var _ = activation.ConfigureAwait(false);
        activation.Configure();

        Assert.True(
            activation.TryResolveActorPacket(
                typeof(ProbeActor),
                CreateHeader("first"),
                out var descriptor
            )
        );
        Assert.NotNull(descriptor);

        var actorA = new ProbeActor("actor-a");
        var actorB = new ProbeActor("actor-b");
        var stateA = new ZLinkActorRuntimeState(actorA.ActorId);
        var stateB = new ZLinkActorRuntimeState(actorB.ActorId);

        try
        {
            var firstA = DispatchAsync(activation, descriptor, stateA, actorA, "first");
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var firstB = DispatchAsync(activation, descriptor, stateB, actorB, "first");
            await probe.ActorBStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var secondA = DispatchAsync(activation, descriptor, stateA, actorA, "second");
            await Task.Delay(100);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

            probe.ReleaseActorAFirst.SetResult();
            await probe.ActorASecondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.WhenAll(firstA, firstB, secondA).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(
                new[]
                {
                    "actor-a:first:start",
                    "actor-b:first:start",
                    "actor-a:first:end",
                    "actor-a:second:start",
                },
                probe.Events.ToArray()
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await Task.WhenAll(
                stateA.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask(),
                stateB.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask()
            );
        }
    }

    [Fact]
    public async Task EntrySpotRouteDispatch_UsesRoutedMessagesAlreadyDrainedByBackendCallback()
    {
        var probe = new RouteDispatchProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<ProbeRouteHandler>()
            .BuildServiceProvider();
        var spot = new CapturingSpot();
        var (activation, runtime) = CreateActivationWithRuntime(services, spot);
        await using var _ = activation.ConfigureAwait(false);
        activation.Configure();

        var pump = new ZLinkEntrySpotDispatchPump(
            runtime,
            activation,
            new ZLinkRuntimeTaskRunner(new ThrowingRuntimeErrorSink(), CancellationToken.None),
            "entry"
        );
        pump.Attach(spot);

        var received = CreateRoutedReceived("routed-ok");
        await spot.RaiseDispatch(
                new ZLinkBackendSpotDispatchInfo(
                    null,
                    ZLinkBackendSpotDispatchEvent.RouteReadable,
                    RoutedMessages: [received]
                )
            )
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("routed-ok", await probe.Message.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EntrySpotRouteDispatch_ReturnsOwnedResultWithoutRecordRunnerTask(
        bool alreadyDrained
    )
    {
        var probe = new EntryTimerSerialProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<BlockingProbeRouteHandler>()
            .BuildServiceProvider();
        var spot = new CapturingSpot();
        var (activation, runtime) = CreateActivationWithRuntime(
            services,
            spot,
            typeof(TimerProbeEntrySpot)
        );
        await using var cleanup = activation.ConfigureAwait(false);
        activation.Configure();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            CancellationToken.None
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(runtime, activation, runner, "entry");
        pump.Attach(spot);
        var first = CreateRoutedReceived("first");
        if (!alreadyDrained)
        {
            spot.Routes.Enqueue(first);
        }
        var submitted = spot.SubmitDispatch(
            new ZLinkBackendSpotDispatchInfo(
                null,
                ZLinkBackendSpotDispatchEvent.RouteReadable,
                RoutedMessages: alreadyDrained ? [first] : null
            )
        );
        Assert.False(probe.RouteStarted.Task.IsCompleted);
        Assert.NotNull(submitted.Drain);
        Assert.False(submitted.Completion.IsCompleted);
        var drain = submitted.Drain(CancellationToken.None);
        var dispatched = submitted.Completion;
        try
        {
            await probe.RouteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(dispatched.IsCompleted);
            Assert.Empty(runner.ActiveOnSupervisorLane);
            Assert.True(first.Parts[0].Size > 0);
            Assert.Equal(new[] { "route:start" }, probe.Events.ToArray());
        }
        finally
        {
            probe.ReleaseRoute.TrySetResult();
        }
        await dispatched.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        await drain.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[] { "route:start", "route:end" }, probe.Events.ToArray());
        Assert.True(MessageTestAssertions.IsDisposed(first.Parts[0]));
        await runner.StopAsync();
    }

    [Fact]
    public async Task EntrySpotRouteDispatch_CancelledSubmissionReleasesEveryUnacceptedRecord()
    {
        var probe = new EntryTimerSerialProbe();
        using var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<BlockingProbeRouteHandler>()
            .BuildServiceProvider();
        var spot = new CapturingSpot();
        var (activation, runtime) = CreateActivationWithRuntime(
            services,
            spot,
            typeof(TimerProbeEntrySpot)
        );
        await using var cleanup = activation.ConfigureAwait(false);
        activation.Configure();
        var runner = new ZLinkRuntimeTaskRunner(
            new ThrowingRuntimeErrorSink(),
            new CancellationToken(canceled: true)
        );
        await using var pump = new ZLinkEntrySpotDispatchPump(runtime, activation, runner, "entry");
        pump.Attach(spot);
        using var first = CreateRoutedReceived("first");
        using var second = CreateRoutedReceived("second");

        var submitted = spot.SubmitDispatch(
            new ZLinkBackendSpotDispatchInfo(
                null,
                ZLinkBackendSpotDispatchEvent.RouteReadable,
                RoutedMessages: [first, second]
            )
        );

        Assert.Null(submitted.Drain);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            submitted.Completion.AsTask()
        );
        Assert.False(probe.RouteStarted.Task.IsCompleted);
        Assert.Empty(runner.ActiveOnSupervisorLane);
        Assert.True(MessageTestAssertions.IsDisposed(first.Parts[0]));
        Assert.True(MessageTestAssertions.IsDisposed(second.Parts[0]));
        await runner.StopAsync();
    }

    [Fact]
    public async Task EntrySpot_Timer_And_Route_Handler_Share_One_Serial_Line()
    {
        var probe = new EntryTimerSerialProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<BlockingProbeRouteHandler>()
            .AddTransient<EntryTimerProbeHandler>()
            .BuildServiceProvider();
        var spot = new CapturingSpot();
        var (activation, _) = CreateActivationWithRuntime(
            services,
            spot,
            typeof(TimerProbeEntrySpot)
        );
        await using var cleanup = activation.ConfigureAwait(false);
        activation.Configure();

        var route = activation
            .DispatchRouteAsync(CreateRoutedReceived("hold"), CancellationToken.None)
            .AsTask();
        await probe.RouteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await using var timer = await activation.AddTimer<EntryTimerProbeHandler>(
            "entry.serial",
            TimeSpan.FromMilliseconds(1)
        );
        var early = await Task.WhenAny(
            probe.TimerStarted.Task,
            Task.Delay(TimeSpan.FromMilliseconds(50))
        );
        Assert.NotSame(probe.TimerStarted.Task, early);

        probe.ReleaseRoute.TrySetResult();
        await route.WaitAsync(TimeSpan.FromSeconds(5));
        await probe.TimerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var events = probe.Events.ToArray();
        Assert.Equal(new[] { "route:start", "route:end" }, events[..2]);
        Assert.All(events[2..], entry => Assert.Equal("timer:start", entry));
    }

    [Fact]
    public async Task EntrySpotTimerKeepsPendingTickWhileOwnerAdmissionIsClosed()
    {
        var probe = new EntryTimerSerialProbe();
        var locationTime = new ManualTimeProvider();
        var timerTime = new ControllableTimeProvider();
        SpotCloseFaultStore store = null!;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(TimerProbeEntrySpot),
            locationStoreWrapper: inner => store = new SpotCloseFaultStore(inner),
            locationTimeProvider: locationTime,
            joinTimeProvider: timerTime,
            entryTimerProbe: probe
        );
        try
        {
            var locations = runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
            var activation = Assert.IsType<ZLinkEntrySpotActivation>(
                runtime
                    .GetSpotNodeRuntime("entry", RoutingId.From("entry-node"))
                    .EntrySpotActivation
            );
            var period = TimeSpan.FromSeconds(1);
            var timeout = TimeSpan.FromSeconds(5);
            var firstDue = timerTime.WaitForNextTimerAsync(period);
            await using var timer =
                await activation.EntrySpot.Context.AddTimer<EntryTimerProbeHandler>(
                    "entry.lease",
                    period,
                    new ZLinkTimerOptions { OverrunPolicy = ZLinkTimerOverrunPolicy.DelayNextTick }
                );
            await firstDue.WaitAsync(timeout);
            var secondDue = timerTime.WaitForNextTimerAsync(period);
            timerTime.AdvanceMonotonic(period);
            await secondDue.WaitAsync(timeout);
            Assert.Equal(new[] { "timer:start" }, probe.Events.ToArray());

            store.BeforeRead = _ =>
                Task.FromException(new InvalidOperationException("Store unavailable."));
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            locationTime.AdvanceMonotonicOnly(TimeSpan.FromMinutes(1));
            Assert.False(locations.IsOwnerAdmissionOpen);
            var pendingDue = timerTime.WaitForNextTimerAsync(period);
            timerTime.AdvanceMonotonic(period);
            await pendingDue.WaitAsync(timeout);
            Assert.Equal(new[] { "timer:start" }, probe.Events.ToArray());

            store.BeforeRead = null;
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
            var resumedDue = timerTime.WaitForNextTimerAsync(period);
            timerTime.AdvanceMonotonic(period);
            await resumedDue.WaitAsync(timeout);
            Assert.Equal(new[] { "timer:start", "timer:start" }, probe.Events.ToArray());
        }
        finally
        {
            store.BeforeRead = null;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task FailingStopCallbackDoesNotLeaveHeldEntrySpotWork()
    {
        var limit = TimeSpan.FromSeconds(5);
        var services = new ServiceCollection().BuildServiceProvider();
        var (activation, _) = CreateActivationWithRuntime(
            services,
            new CapturingSpot(),
            typeof(TimerProbeEntrySpot)
        );
        CancellationToken stopToken = default;
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            activation._serial.TryPostApplicationWithAdmission(
                ct =>
                {
                    stopToken = ct;
                    return ValueTask.CompletedTask;
                },
                transferred: false,
                out var first
            )
        );
        await first.Completion.WaitAsync(limit);
        using var registration = stopToken.Register(static () =>
            throw new InvalidOperationException("stop callback")
        );

        // An accepted timer tick reaches the queue like this. No drain is scheduled for it,
        // because the queue has nothing it may run while the gate is paused.
        var calls = 0;
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            activation._serial.TryPostApplicationWithAdmission(
                _ =>
                {
                    Interlocked.Increment(ref calls);
                    return ValueTask.CompletedTask;
                },
                transferred: false,
                out var held,
                executionState: new PausedExecutionRecord(),
                operation: new ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease(
                    null!,
                    null!,
                    null,
                    countsRequest: false
                )
            )
        );
        Assert.False(held.Completion.IsCompleted);

        Assert.ThrowsAny<Exception>(activation.CancelActiveOperations);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            held.Completion.WaitAsync(limit)
        );
        Assert.Equal(0, Volatile.Read(ref calls));

        // Disposal reports the same callback failure and must not wait for the held work.
        var failure = await Record.ExceptionAsync(() =>
            activation.DisposeAsync().AsTask().WaitAsync(limit)
        );
        Assert.NotNull(failure);
        Assert.IsNotType<TimeoutException>(failure);
    }

    [Fact]
    public async Task Application_signaled_defer_blocks_later_framework_operations_and_continues_without_relocation()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "application-signaled",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.SpotWide,
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
        );
        var spot = new RelocationReadyProbeSpot(activation);
        activation.AttachSpot(spot);
        await using var cleanup = activation.ConfigureAwait(false);
        var cachedOutbound = activation.Outbound;

        using (var handler = ZLinkSpotRelocationReadyHandlerScope.Open(activation))
        {
            var deferred = activation.RelocationReady();
            deferred.Defer();

            var error = Assert.Throws<ZLinkFrameworkException>(() => _ = activation.Outbound);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
            var cachedError = Assert.Throws<ZLinkFrameworkException>(() =>
                cachedOutbound.SendToSpot("another-spot", new ProbeRouteMessage("blocked"))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, cachedError.Kind);
            handler.Complete();
        }

        var completion = await spot.NextCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkSpotRelocationReadyOutcome.Continued, completion.Outcome);
    }

    [Fact]
    public async Task Application_signaled_turn_installs_its_seal_before_the_next_turn_and_completes_before_abort()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "application-signaled-cut",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.SpotWide,
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
        );
        var spot = new RelocationReadyProbeSpot(activation);
        activation.AttachSpot(spot);
        await using var cleanup = activation.ConfigureAwait(false);

        var pendingSeal = activation.WaitForRelocationReadyTurnAsync(CancellationToken.None);
        using (var handler = ZLinkSpotRelocationReadyHandlerScope.Open(activation))
        {
            activation.RelocationReady().Defer();
            handler.Complete();
        }

        var seal = await pendingSeal.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(seal);
        Assert.False(activation.IsRelocationReady);
        await activation.CompleteRelocationReadyBeforeAbortAsync(seal, CancellationToken.None);
        Assert.False(activation.IsRelocationReady);
        Assert.Equal(
            ZLinkSpotRelocationReadyOutcome.Continued,
            (await spot.NextCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5))).Outcome
        );
        Assert.True(await activation.AbortRelocationAsync(seal));
        Assert.True(activation.IsRelocationReady);
    }

    [Fact]
    public async Task Application_signaled_wait_ends_when_close_commits()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "app-signaled-close",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.SpotWide,
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
        );
        await using var cleanup = activation.ConfigureAwait(false);

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var waiting = activation.WaitForRelocationReadyTurnAsync(deadline.Token);
        Assert.False(waiting.IsCompleted);

        activation.BeginCommittedClose("test");

        Assert.Null(await waiting.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task Application_signaled_target_callback_retries_before_admission_opens()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "application-signaled-target",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.SpotWide,
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
        );
        var spot = new RelocationReadyProbeSpot(activation, failFirstRelocatedCallback: true);
        activation.AttachSpot(spot);
        await using var cleanup = activation.ConfigureAwait(false);
        var seal = await activation.SealRelocationAsync(CancellationToken.None);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            activation
                .InvokeTargetRelocationReadyCompletedAsync(seal, CancellationToken.None)
                .AsTask()
        );
        Assert.False(activation.IsRelocationReady);

        await activation.InvokeTargetRelocationReadyCompletedAsync(seal, CancellationToken.None);
        Assert.False(activation.IsRelocationReady);
        Assert.Equal(2, spot.RelocatedCallbackCount);
        Assert.All(spot.AdmissionWasClosed, Assert.True);

        Assert.True(await activation.AbortRelocationAsync(seal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Relocation_completion_cannot_reattach_restored_timer_before_initialization(
        bool configureFails
    )
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "completion-timer-target",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.SpotWide,
            ZLinkSpotRelocationCoordinationMode.ApplicationSignaled,
            restoreLogicalTimers: true
        );
        var spot = new RelocationCompletionTimerSpot(activation);
        activation.AttachSpot(spot);
        await using var cleanup = activation.ConfigureAwait(false);
        await activation.RestoreLogicalTimersAsync([
            ZLinkSpotTimerRelocationCodec.Encode(
                new ZLinkSpotLogicalTimerSnapshot(
                    typeof(RelocationCompletionTimerHandler),
                    typeof(RelocationCompletionTimerSpot),
                    new ZLinkTimerLogicalSnapshot(
                        "round",
                        TimeSpan.FromHours(1),
                        new ZLinkTimerOptions(),
                        DateTimeOffset.UnixEpoch,
                        5,
                        5,
                        DateTimeOffset.UnixEpoch + TimeSpan.FromHours(6),
                        null
                    )
                )
            ),
        ]);
        if (configureFails)
        {
            var failure = new InvalidOperationException("Target configuration failed.");
            Assert.Same(
                failure,
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await activation.ConfigureAsync(
                        [],
                        () => throw failure,
                        null,
                        CancellationToken.None
                    )
                )
            );
        }
        var seal = await activation.TrySealRelocationAsync();
        Assert.NotNull(seal);
        Assert.Single(seal.LogicalTimers);
        Assert.False(activation.IsRelocationReady);
        var error = await Assert.ThrowsAsync<ZLinkConfigurationException>(async () =>
            await activation.InvokeTargetRelocationReadyCompletedAsync(seal, CancellationToken.None)
        );
        Assert.True(spot.CallbackEntered);
        Assert.False(spot.Initialized);
        Assert.False(activation.IsRelocationReady);
        Assert.Equal("SPOT timer registration is sealed for relocation.", error.Message);
        Assert.Contains(nameof(ZLinkSpotTimerRegistry), error.StackTrace);
    }

    private sealed class RelocationCompletionTimerSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
        internal bool CallbackEntered { get; private set; }
        internal bool Initialized { get; private set; }

        public ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Initialized = true;
            return ValueTask.CompletedTask;
        }

        public async ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            Assert.Equal(ZLinkSpotRelocationReadyOutcome.Relocated, completion.Outcome);
            CallbackEntered = true;
            await Context.AddTimer<RelocationCompletionTimerHandler>(
                "round",
                TimeSpan.FromHours(2),
                cancellationToken: cancellationToken
            );
        }
    }

    private sealed class RelocationCompletionTimerHandler
        : IZLinkSpotTimerHandler<RelocationCompletionTimerSpot>
    {
        public ValueTask HandleAsync(
            RelocationCompletionTimerSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task User_spot_concurrent_dispose_callers_wait_for_native_cleanup()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var cleanupStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCleanup = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var nativeSpot = new CapturingSpot
        {
            DisposeHandler = async () =>
            {
                cleanupStarted.TrySetResult();
                await releaseCleanup.Task.ConfigureAwait(false);
            },
        };
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            nativeSpot,
            "spot",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1)
        );
        activation.AttachSpot(new EmptyUserSpot(activation));

        var first = activation.DisposeAsync().AsTask();
        await cleanupStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = activation.DisposeAsync().AsTask();
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        releaseCleanup.TrySetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
        await activation.DisposeAsync();
    }

    [Fact]
    public async Task SpotWidePublicIngressMailboxWaitsForSharedConsumer()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        await using var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "ingress-spot",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1)
        );
        activation.AttachSpot(new EmptyUserSpot(activation));
        var member = new ZLinkActorRuntimeState("member");
        member.JoinSpot(activation);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ingressClaimed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blocker = Task.CompletedTask;
        var ingress = Task.CompletedTask;
        try
        {
            blocker = activation
                ._serial.ExecuteAsync(
                    async (_, _) =>
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            ingress = member
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        ingressClaimed.TrySetResult();
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await Assert.ThrowsAsync<TimeoutException>(() =>
                ingressClaimed.Task.WaitAsync(TimeSpan.FromMilliseconds(100))
            );
        }
        finally
        {
            release.TrySetResult();
            try
            {
                await Task.WhenAll(blocker, ingress).WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await member.InvalidateRuntimeGenerationAfterDispatchesAsync();
            }
        }
    }

    [Fact]
    public async Task UserSpotMemberActorIsExcludedFromStandaloneRetireInventory()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "aggregate-spot",
            RoutingId.From("node"),
            "node",
            "channel",
            TimeSpan.FromSeconds(1)
        );
        activation.AttachSpot(new EmptyUserSpot(activation));
        var standalone = new ZLinkActorRuntimeState("standalone");
        var member = new ZLinkActorRuntimeState("member");
        member.JoinSpot(activation);

        var inventory = ZLinkActorDrainCoordinator.StandaloneActors([standalone, member]);

        Assert.Equal([standalone], inventory);
        await activation.DisposeAsync();
    }

    [Fact]
    public async Task PerActor_source_closing_waits_for_message_follow_and_last_member()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "per-actor-closing",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        var spot = new PerActorClosingProbeSpot(activation);
        activation.AttachSpot(spot);
        var actorRef = new ZLinkBackendActorRef(RoutingId.From("source-node"), "actor-a", 1);
        var actor = RegisterProbeActor(runtime, actorRef);
        var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, actorState);
        activation.PublishRelocatedPerActorMember(actor, actorState);
        await activation.PublishPerActorShellRelocationPlanAsync(
            new ZLinkPerActorShellRelocationPlan(
                RoutingId.From("target-node"),
                2,
                new ZLinkLocationOwnerToken("target-owner", 2),
                3
            )
        );
        var shellSeal = await activation.TrySealPerActorShellRelocationAsync();
        Assert.NotNull(shellSeal);
        var (heldSucceeded, held) = await activation.CommitRelocationAsync(
            shellSeal,
            preserveActorExecution: true
        );
        Assert.True(heldSucceeded);
        Assert.Empty(held);
        var messageFollowDrained = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var closing = activation
            .InvokePerActorRelocationClosingAfterDrainAsync(
                messageFollowDrained.Task,
                CancellationToken.None
            )
            .AsTask();
        Assert.False(spot.ClosingInvoked.Task.IsCompleted);

        messageFollowDrained.TrySetResult();
        var early = await Task.WhenAny(
            spot.ClosingInvoked.Task,
            Task.Delay(TimeSpan.FromMilliseconds(50))
        );
        Assert.NotSame(spot.ClosingInvoked.Task, early);

        _ = await actorState.CommitSpotMembershipAsync(
            activation: null,
            static _ => ValueTask.CompletedTask,
            publishTargetMembership: null,
            CancellationToken.None
        );
        activation.SubmitActorLeft(actor);
        await closing.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkSpotCloseReason.RelocationOut, await spot.ClosingInvoked.Task);
        await activation.DisposeAsync();
    }

    [Fact]
    public async Task PerActor_published_shell_fences_deferred_join_commit_racing_last_detach()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "per-actor-membership-fence",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        activation.AttachSpot(new SerializedJoinSpot(activation));
        await activation.BindDescriptorsAsync(CancellationToken.None);
        var memberRef = new ZLinkBackendActorRef(
            RoutingId.From("source-node"),
            "existing-member",
            1
        );
        var member = RegisterProbeActor(runtime, memberRef);
        var memberState = runtime.GetOrCreateActorState(memberRef.ActorId);
        activation.StageRelocatedPerActorMember(member, memberState);
        activation.PublishRelocatedPerActorMember(member, memberState);
        await activation.PublishPerActorShellRelocationPlanAsync(
            new ZLinkPerActorShellRelocationPlan(
                RoutingId.From("target-node"),
                2,
                new ZLinkLocationOwnerToken("target-owner", 2),
                3
            )
        );
        var candidateRef = new ZLinkBackendActorRef(
            RoutingId.From("source-node"),
            "deferred-candidate",
            1
        );
        var candidate = RegisterProbeActor(runtime, candidateRef);

        var commit = Task.Run(async () =>
            await activation.JoinActorAsync(candidate, ZLinkMessage.Empty, CancellationToken.None)
        );
        var detach = Task.Run(() => activation.DetachRelocatedPerActorMember(member, memberState));

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => commit);
        await detach;
        await activation.WaitForPerActorMembersDrainedAsync(CancellationToken.None);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterStateChange, failure.RetryAdvice);
        Assert.False(activation.TryGetJoinedActor(candidateRef.ActorId, out _));
        Assert.Equal(0, activation.JoinedActorCount);
        await activation.DisposeAsync();
    }

    [Fact]
    public async Task PerActor_detached_cleanup_cancellation_invokes_closing_before_scope_teardown()
    {
        var order = new ClosingTeardownOrderProbe();
        var services = new ServiceCollection()
            .AddSingleton(order)
            .AddScoped<ClosingTeardownDependency>()
            .BuildServiceProvider();
        var scope = services.CreateAsyncScope();
        _ = scope.ServiceProvider.GetRequiredService<ClosingTeardownDependency>();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            scope,
            new CapturingSpot(),
            "per-actor-cancelled-cleanup",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        activation.AttachSpot(new ClosingTeardownProbeSpot(activation, order));
        var actorRef = new ZLinkBackendActorRef(RoutingId.From("source-node"), "member", 1);
        var actor = RegisterProbeActor(runtime, actorRef);
        var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, actorState);
        activation.PublishRelocatedPerActorMember(actor, actorState);
        await activation.PublishPerActorShellRelocationPlanAsync(
            new ZLinkPerActorShellRelocationPlan(
                RoutingId.From("target-node"),
                2,
                new ZLinkLocationOwnerToken("target-owner", 2),
                3
            )
        );
        var messageFollow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var cancellation = new CancellationTokenSource();

        var closing = activation
            .InvokePerActorRelocationClosingAfterDrainAsync(messageFollow.Task, cancellation.Token)
            .AsTask();
        cancellation.Cancel();
        await closing.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(order.ClosingInvoked);
        Assert.False(order.ScopeDisposed);

        await activation.DisposeAsync();
        Assert.True(order.ScopeDisposed);
        Assert.True(order.ClosingPrecededScopeDisposal);
    }

    [Fact]
    public async Task PerActor_rejected_detached_cleanup_uses_shutdown_cancellation_and_finishes_bounded()
    {
        var order = new ClosingTeardownOrderProbe();
        var services = new ServiceCollection()
            .AddSingleton(order)
            .AddScoped<ClosingTeardownDependency>()
            .BuildServiceProvider();
        var scope = services.CreateAsyncScope();
        _ = scope.ServiceProvider.GetRequiredService<ClosingTeardownDependency>();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            scope,
            new CapturingSpot(),
            "per-actor-rejected-detached-cleanup",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        activation.AttachSpot(new ClosingTeardownProbeSpot(activation, order));
        var actorRef = new ZLinkBackendActorRef(
            RoutingId.From("source-node"),
            "remaining-member",
            1
        );
        var actor = RegisterProbeActor(runtime, actorRef);
        var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, actorState);
        activation.PublishRelocatedPerActorMember(actor, actorState);
        await activation.PublishPerActorShellRelocationPlanAsync(
            new ZLinkPerActorShellRelocationPlan(
                RoutingId.From("target-node"),
                2,
                new ZLinkLocationOwnerToken("target-owner", 2),
                3
            )
        );

        Assert.True(runtime.ShutdownToken.IsCancellationRequested);
        Assert.False(runtime.TryRunDetached("prove-rejection", _ => ValueTask.CompletedTask));

        await ZLinkSpotNodeCatalog
            .ScheduleRelocatedSourceCleanupAsync(runtime, activation)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(order.ClosingInvoked);
        Assert.True(order.ScopeDisposed);
        Assert.True(order.ClosingPrecededScopeDisposal);
        Assert.True(activation.IsDisposed);
    }

    [Fact]
    public async Task Entry_spot_concurrent_dispose_callers_wait_for_scope_cleanup_failure()
    {
        var cleanup = new BlockingScopeCleanup();
        var services = new ServiceCollection()
            .AddSingleton(cleanup)
            .AddScoped<BlockingScopeDependency>()
            .BuildServiceProvider();
        var (activation, _) = CreateActivationWithRuntime(
            services,
            new CapturingSpot(),
            typeof(ScopeCleanupEntrySpot)
        );

        var first = activation.DisposeAsync().AsTask();
        await cleanup.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = activation.DisposeAsync().AsTask();
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        cleanup.Release.TrySetResult();
        await Assert.ThrowsAsync<InvalidOperationException>(() => first);
        await Assert.ThrowsAsync<InvalidOperationException>(() => second);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            activation.DisposeAsync().AsTask()
        );
        Assert.Equal(1, cleanup.DisposeCount);
    }

    [Fact]
    public async Task Entry_spot_concurrent_dispose_callers_wait_for_blocked_serial_handler()
    {
        var probe = new BlockingDisposeRouteProbe();
        var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<BlockingDisposeRouteHandler>()
            .BuildServiceProvider();
        var (activation, _) = CreateActivationWithRuntime(
            services,
            new CapturingSpot(),
            typeof(BlockingDisposeEntrySpot)
        );
        activation.Configure();

        var dispatch = activation
            .DispatchRouteAsync(CreateRoutedReceived("blocked-dispose"), CancellationToken.None)
            .AsTask();
        await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var first = activation.DisposeAsync().AsTask();
        var second = activation.DisposeAsync().AsTask();
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);

        probe.Release.TrySetResult();
        try
        {
            await dispatch.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (OperationCanceledException)
        {
            // Disposal may cancel the active handler before its released
            // continuation completes. Both terminal outcomes are valid; the
            // contract under test is that finalization waits for that outcome.
        }
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Entry_spot_disposal_joins_shared_cancellation_callbacks_outside_its_lane()
    {
        var probe = new BlockingDisposeRouteProbe();
        await using var services = new ServiceCollection()
            .AddSingleton(probe)
            .AddTransient<BlockingDisposeRouteHandler>()
            .BuildServiceProvider();
        var (activation, _) = CreateActivationWithRuntime(
            services,
            new CapturingSpot(),
            typeof(BlockingDisposeEntrySpot)
        );
        activation.Configure();
        var dispatch = activation
            .DispatchRouteAsync(CreateRoutedReceived("cancel-dispose"), CancellationToken.None)
            .AsTask();
        var callbackFinalization = new TaskCompletionSource<Task>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseCallback = new ManualResetEventSlim();
        Task? cancellation = null;
        try
        {
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var registration = probe.ExecutionToken.UnsafeRegister(
                _ =>
                {
                    callbackFinalization.TrySetResult(activation.DisposeAsync().AsTask());
                    Assert.True(releaseCallback.Wait(TimeSpan.FromSeconds(5)));
                },
                null
            );
            cancellation = Task.Run(activation.CancelActiveOperations);
            var callbackDisposal = await callbackFinalization.Task.WaitAsync(
                TimeSpan.FromSeconds(5)
            );
            probe.Release.TrySetResult();
            try
            {
                await dispatch.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (OperationCanceledException) { }
            var disposal = activation.DisposeAsync().AsTask();
            Assert.Same(callbackDisposal, disposal);
            Assert.False(cancellation.IsCompleted);
            Assert.False(disposal.IsCompleted);

            releaseCallback.Set();
            await cancellation.WaitAsync(TimeSpan.FromSeconds(5));
            await disposal.WaitAsync(TimeSpan.FromSeconds(5));
            activation.CancelActiveOperations();
        }
        finally
        {
            releaseCallback.Set();
            probe.Release.TrySetResult();
            if (cancellation is not null)
                await cancellation.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                await dispatch.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (OperationCanceledException) { }
            await activation.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Spot_Node_And_Catalog_Repeated_Dispose_Callers_Share_Finalization()
    {
        var cleanupStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCleanup = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var node = new CapturingSpotNode
        {
            DisposeHandler = async () =>
            {
                cleanupStarted.TrySetResult();
                await releaseCleanup.Task.ConfigureAwait(false);
            },
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            var target = runtime.GetSpotNodeRuntime("entry");
            var catalog = target.Catalog;

            var firstCatalog = catalog.DisposeAsync().AsTask();
            var secondCatalog = catalog.DisposeAsync().AsTask();
            Assert.Same(firstCatalog, secondCatalog);
            await Task.WhenAll(firstCatalog, secondCatalog).WaitAsync(TimeSpan.FromSeconds(5));

            var firstNode = target.DisposeAsync().AsTask();
            await cleanupStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var secondNode = target.DisposeAsync().AsTask();
            Assert.Same(firstNode, secondNode);
            Assert.False(secondNode.IsCompleted);

            releaseCleanup.TrySetResult();
            await Task.WhenAll(firstNode, secondNode).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, Volatile.Read(ref node.RuntimeContextDisposeCount));
        }
        finally
        {
            releaseCleanup.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
            Assert.Equal(1, Volatile.Read(ref node.RuntimeContextDisposeCount));
        }
    }

    [Fact]
    public async Task Spot_catalog_dispose_closes_creation_admission_and_waits_for_accepted_create()
    {
        var probe = new BlockingSpotCreateProbe();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: probe
        );
        try
        {
            var creation = runtime.CreateAsync<BlockingCreateSpot>().AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;

            var firstDispose = catalog.DisposeAsync().AsTask();
            var secondDispose = catalog.DisposeAsync().AsTask();
            Assert.Same(firstDispose, secondDispose);
            Assert.False(firstDispose.IsCompleted);
            await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                await runtime.CreateAsync<BlockingCreateSpot>()
            );
            await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                await runtime.GetOrCreateAsync<BlockingCreateSpot>("post-close")
            );

            probe.Release.TrySetResult();
            _ = await creation.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.WhenAll(firstDispose, secondDispose).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Single(node.CreatedSpots);
            Assert.Equal(1, node.CreatedSpots[0].DisposeCount);
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CreateAsync_And_CloseAsync_Keep_UserSpotGauge_Balanced()
    {
        var deltas = new List<long>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.spot.count"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "spot_kind" && Equals(tag.Value, "user"))
                        deltas.Add(value);
            }
        );
        listener.Start();

        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(EmptyUserSpot)
        );
        try
        {
            var created = await runtime.CreateAsync<EmptyUserSpot>();
            var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await runtime
                    .Services.GetRequiredService<ZLinkLocationRuntime>()
                    .Store.ReadAuthorityAsync(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(created.Spot.SpotId)
                    )
            );
            Assert.Equal(authority.Snapshot.ObjectGeneration, created.Spot.ObjectGeneration);

            Assert.Equal(1, deltas.Sum());
            Assert.True(await runtime.CloseAsync(created.Spot));
            Assert.Equal(0, deltas.Sum());
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalSpotClose_RejectsAStaleObjectGeneration()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(EmptyUserSpot)
        );
        try
        {
            var created = await runtime.CreateAsync<EmptyUserSpot>();
            var staleGeneration = created.Spot.ObjectGeneration == 1 ? 2UL : 1UL;
            // The manager hands the owner node the SpotRef generation; the owner
            // never closes another incarnation of the same Spot ID (spec §7).
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime
                    .GetSpotNodeRuntime("entry")
                    .CloseAsync(created.Spot.SpotId, staleGeneration, CancellationToken.None)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
            Assert.True(await runtime.CloseAsync(created.Spot));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task PerActor_relocation_destination_requires_exact_published_shell()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(EmptyUserSpot),
            userSpotExecutionMode: ZLinkUserSpotExecutionMode.PerActor
        );
        try
        {
            var created = await runtime.CreateAsync<EmptyUserSpot>();
            var spotNode = runtime.GetSpotNodeRuntime("entry");
            var owner = runtime.Services.GetRequiredService<ZLinkLocationRuntime>().OwnerToken;
            var authority = new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "probe",
                "actor-a",
                created.Spot.SpotId,
                created.Spot.ObjectGeneration,
                ZLinkSpotKind.User,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "entry",
                spotNode.Node.RoutingId,
                spotNode.Node.MeshStatus().LifecycleGeneration
            );

            var activation = ZLinkStandaloneActorRelocationRuntime.ResolveTargetMembership(
                spotNode,
                authority
            );
            Assert.NotNull(activation);
            Assert.Equal(ZLinkUserSpotExecutionMode.PerActor, activation.ExecutionMode);
            var actor = RegisterProbeActor(runtime, actorRef);
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            activation.StageRelocatedPerActorMember(actor, actorState);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Same(activation, actorState.LiveActivation);
            activation.PublishRelocatedPerActorMember(actor, actorState);
            activation.PublishRelocatedPerActorMember(actor, actorState);
            Assert.Equal(1, activation.JoinedActorCount);
            await activation.PublishPerActorShellRelocationPlanAsync(
                new ZLinkPerActorShellRelocationPlan(
                    spotNode.Node.RoutingId,
                    spotNode.Node.MeshStatus().LifecycleGeneration,
                    owner,
                    1
                )
            );
            var membersDrained = activation.WaitForPerActorMembersDrainedAsync(
                CancellationToken.None
            );
            Assert.False(membersDrained.IsCompleted);
            activation.DetachRelocatedPerActorMember(actor, actorState);
            await membersDrained;
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Null(actorState.LiveActivation);
            activation.StageRelocatedPerActorMember(actor, actorState);
            activation.AbortStagedRelocatedPerActorMember(actor, actorState);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Null(actorState.LiveActivation);

            foreach (
                var invalid in new[]
                {
                    authority with
                    {
                        CurrentSpotGeneration = checked(authority.CurrentSpotGeneration + 1),
                    },
                    authority with
                    {
                        CurrentSpotKind = ZLinkSpotKind.Instance,
                    },
                    authority with
                    {
                        OwnerId = "wrong-owner",
                    },
                }
            )
            {
                var error = Assert.Throws<ZLinkFrameworkException>(() =>
                    ZLinkStandaloneActorRelocationRuntime.ResolveTargetMembership(spotNode, invalid)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task CloseAsync_DoesNotCloseSpotWhenConcurrentJoinCommitsFirst()
    {
        var probe = new BlockingActorJoinProbe();
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingActorJoinSpot),
            blockingActorJoinProbe: probe
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<BlockingActorJoinSpot>();
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;
            var activation = Assert.Single(
                catalog.Spots,
                candidate => candidate.SpotId == created.Spot.SpotId
            );

            var join = activation
                .JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None)
                .AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var close = runtime.CloseAsync(created.Spot).AsTask();
            Assert.False(close.IsCompleted);

            probe.Release.TrySetResult();
            Assert.True((await join.WaitAsync(TimeSpan.FromSeconds(5))).Accepted);
            Assert.False(await close.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.NotNull(await catalog.GetAsync(created.Spot.SpotId, CancellationToken.None));
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task JoinActorAsync_RetainsLifecycleOwnerThroughJoinedCallback()
    {
        var probe = new BlockingActorJoinProbe();
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingActorJoinSpot),
            blockingActorJoinProbe: probe
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<BlockingActorJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                candidate => candidate.SpotId == created.Spot.SpotId
            );
            var join = activation
                .JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None)
                .AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            probe.Release.TrySetResult();
            Assert.True((await join.WaitAsync(TimeSpan.FromSeconds(5))).Accepted);
            Assert.True(probe.ActorJoinWasLifecycle);
            Assert.True(probe.JoinedWasLifecycle);
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LeaveActorFromContextAsync_SharedGateProgressesActorIngressBeforeResumingLeave()
    {
        var probe = new BlockingActorJoinProbe();
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingActorJoinSpot),
            blockingActorJoinProbe: probe,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal
        );
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<BlockingActorJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                candidate => candidate.SpotId == created.Spot.SpotId
            );
            probe.Release.TrySetResult();
            Assert.True(
                (
                    await activation.JoinActorAsync(actor, ZLinkMessage.Empty, cancellation.Token)
                ).Accepted
            );
            await activation.LeaveActorFromContextAsync(actor, cancellation.Token);
            Assert.Equal(0, activation.JoinedActorCount);
            Assert.Null(runtime.GetOrCreateActorState(actorRef.ActorId).LiveActivation);
        }
        finally
        {
            probe.Release.TrySetResult();
            cancellation.Cancel();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LeaveActorFromContextAsync_EndsAfterMembershipResultIsDecided()
    {
        var probe = new BlockingActorJoinProbe();
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingActorJoinSpot),
            blockingActorJoinProbe: probe
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<BlockingActorJoinSpot>();
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                candidate => candidate.SpotId == created.Spot.SpotId
            );
            probe.Release.TrySetResult();
            Assert.True(
                (
                    await activation.JoinActorAsync(
                        actor,
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                ).Accepted
            );
            Assert.Equal(1, activation.JoinedActorCount);
            await activation.LeaveActorFromContextAsync(actor, CancellationToken.None);
            // Gate §7: the leave lifecycle item ends when its membership result
            // is decided, so a later lifecycle item (Close) reads it.
            Assert.Equal(0, activation.JoinedActorCount);
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task UserSpotJoin_AuthorityCasFailureNeverPublishesTargetMembership()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(JoinTargetSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<JoinTargetSpot>();
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;
            var activation = Assert.Single(
                catalog.Spots,
                candidate => candidate.SpotId == created.Spot.SpotId
            );
            var store = runtime.Services.GetRequiredService<ZLinkLocationRuntime>().Store;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(key)
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    current.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );

            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await activation.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None)
            );

            Assert.False(activation.ContainsActor(actor.Context.ActorId));
            Assert.Equal(0, activation.JoinedActorCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Spot_catalog_dispose_waits_for_accepted_get_or_create_and_shares_cleanup_failure()
    {
        var probe = new BlockingSpotCreateProbe();
        var cleanupFailure = new InvalidOperationException("user spot cleanup failed");
        var node = new CapturingSpotNode
        {
            CreatedSpotFactory = () =>
                new CapturingSpot
                {
                    DisposeHandler = () => ValueTask.FromException(cleanupFailure),
                },
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: probe
        );
        try
        {
            var creation = runtime.GetOrCreateAsync<BlockingCreateSpot>("blocked-create").AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;
            var firstDispose = catalog.DisposeAsync().AsTask();
            var secondDispose = catalog.DisposeAsync().AsTask();
            Assert.Same(firstDispose, secondDispose);
            Assert.False(firstDispose.IsCompleted);
            await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                await runtime.GetOrCreateAsync<BlockingCreateSpot>("blocked-create")
            );

            probe.Release.TrySetResult();
            _ = await creation.WaitAsync(TimeSpan.FromSeconds(5));
            var firstFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                firstDispose
            );
            var secondFailure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                secondDispose
            );
            Assert.Same(cleanupFailure, firstFailure);
            Assert.Same(cleanupFailure, secondFailure);
            Assert.Same(firstDispose, catalog.DisposeAsync().AsTask());
            Assert.Single(node.CreatedSpots);
            Assert.Equal(1, node.CreatedSpots[0].DisposeCount);
        }
        finally
        {
            probe.Release.TrySetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await runtime.StopAsync(CancellationToken.None)
            );
        }
    }

    [Fact]
    public async Task GetOrCreateAsync_CallerCancellationOnlyStopsThatCallersWait()
    {
        var probe = new BlockingSpotCreateProbe();
        var node = new CapturingSpotNode();
        const string spotId = "shared-create-cancellation";
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: probe
        );
        using var ownerCancellation = new CancellationTokenSource();
        try
        {
            var owner = runtime
                .GetOrCreateAsync<BlockingCreateSpot>(
                    spotId,
                    ZLinkMessage.Empty,
                    ownerCancellation.Token
                )
                .AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var waiter = runtime.GetOrCreateAsync<BlockingCreateSpot>(spotId).AsTask();
            ownerCancellation.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                owner.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.False(waiter.IsCompleted);

            probe.Release.TrySetResult();
            var result = await waiter.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(spotId, result.Spot.SpotId);
            Assert.Equal(ZLinkSpotCreateState.Existing, result.State);
            Assert.Single(node.CreatedSpots);
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Current_Spot_Publish_Emits_Sent_With_Spot_Rid_And_Current_Flow()
    {
        var root = Path.Combine(Path.GetTempPath(), $"zlink-current-publish-{Guid.NewGuid():N}");
        var logPath = Path.Combine(root, "flow.log");
        var node = new CapturingSpotNode();
        using var loggerFactory = CreateFlowTestLoggerFactory();
        var (runtime, _) = await CreateStartedRuntimeAsync(node, loggerFactory: loggerFactory);
        runtime.Registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);

        try
        {
            var activation = Assert.IsType<ZLinkEntrySpotActivation>(
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation
            );
            await activation
                .Outbound.Publish("entry", "events", new ProbeRouteMessage("published"))
                .Async();

            // 02-spot-messaging.ko.md §4.4: publish completes at worker handoff.
            // Observe backend completion before asserting that the delivered
            // envelope preserves flow identity and has no request correlation.
            await node.EntrySpotBackend.PublishCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var header = Assert.IsType<ZLinkEnvelopeHeader>(node.EntrySpotBackend.PublishedHeader);
            Assert.Null(header.CorrelationId);
            Assert.True(ZlinkStreamFlowId.IsValid(header.FlowId));
            Assert.Equal(ZLinkFlowOrigin.Application, header.FlowOrigin);
            // 52-message-flow-tracing.ko.md §3·§9: Logical Multicast와 classic fanout
            // publish는 message-flow event를 만들지 않는다. Flow identity는 envelope
            // header로만 전파한다.
            Assert.False(File.Exists(logPath));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task External_Spot_Publish_Emits_Internal_Publisher_Rid_Without_Correlation()
    {
        var root = Path.Combine(Path.GetTempPath(), $"zlink-external-publish-{Guid.NewGuid():N}");
        var logPath = Path.Combine(root, "flow.log");
        var node = new CapturingSpotNode();
        using var loggerFactory = CreateFlowTestLoggerFactory();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            loggerFactory: loggerFactory,
            includeEntryChannelMembership: true
        );
        runtime.Registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);

        try
        {
            await new ZLinkSpotPublisherClientService(runtime)
                .Publish("entry", "events", new ProbeRouteMessage("published"))
                .Async();

            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                        node.CreatedSpots.Count == 1
                        && node.CreatedSpots[0].PublishedHeader is not null,
                    TimeSpan.FromSeconds(5)
                )
            );
            var publisher = Assert.Single(node.CreatedSpots);
            var header = Assert.IsType<ZLinkEnvelopeHeader>(publisher.PublishedHeader);
            Assert.Null(header.CorrelationId);
            Assert.True(ZlinkStreamFlowId.IsValid(header.FlowId));
            Assert.Equal(ZLinkFlowOrigin.Application, header.FlowOrigin);
            // 52-message-flow-tracing.ko.md §3·§9: Logical Multicast publish는
            // message-flow event를 만들지 않는다. 외부 publisher identity는 envelope
            // header와 내부 publisher Spot으로만 관찰한다.
            Assert.False(File.Exists(logPath));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
    }

    [Fact]
    public async Task RouteMesh_Channel_Index_Ignores_PostStartup_Registration_Mutation()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        runtime
            .Registration.SpotNodes["entry"]
            .ChannelMemberships.Add(new ZLinkMeshChannelMembership { ChannelName = "late" });

        try
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                new ZLinkSpotPublisherClientService(runtime)
                    .Publish("late", "events", new ProbeRouteMessage("published"))
                    .Async()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            Assert.Empty(node.CreatedSpots);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_NoBindRequest_RepliesViaNoBind_AndDoesNotBindSession()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(actorRef, "request", "ok", requestId: 42, flags: 1),
                CancellationToken.None
            );

            var reply = Assert.Single(node.NoBindReplies);
            Assert.Equal(actorRef, reply.Actor);
            Assert.Equal(RoutingId.From("entry-node"), reply.SourceNodeRid);
            Assert.Equal(RoutingId.From("source-session"), reply.SourceSessionRid);
            Assert.Equal<ulong>(42, reply.RequestId);
            Assert.Equal<uint>(1, reply.Flags);
            Assert.Empty(node.BoundSessionReplies);
            Assert.False(runtime.TryGetActorBoundSession(actor.ActorId, out _));

            var decoded = DecodeReplyFrame<ProbeReply>(Assert.Single(reply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Response, decoded.Header.Kind);
            Assert.Equal("ok:actor-a", decoded.Payload.Value);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_Uses_The_State_Accepted_By_The_Target_Queue()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        ZLinkActorRuntimeState? acceptedState = null;
        try
        {
            _ = RegisterProbeActor(runtime, actorRef);
            acceptedState = runtime.GetOrCreateActorState(actorRef.ActorId);
            var parts = CreateActorRequestParts(
                actorRef,
                "request",
                "accepted-state",
                requestId: 43,
                flags: 1
            );
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                parts
            );
            var manager = runtime._actorSessionManager;
            var registry = manager._actorSessions;
            var actorId = ZLinkActorId.FromBoundary(actorRef.ActorId, "actorId");
            registry.RemoveIfCurrent(actorId, acceptedState);
            var successor = registry.GetOrCreate(actorId);
            successor.BindNativeActorRef(actorRef with { Generation = actorRef.Generation + 1 });

            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            await pipeline.DispatchAsync(frames, CancellationToken.None);

            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ProbeReply>(Assert.Single(reply.Parts));
            Assert.Equal("accepted-state:actor-a", decoded.Payload.Value);
            Assert.Null(successor.Actor);
        }
        finally
        {
            try
            {
                if (acceptedState is not null)
                    await acceptedState.InvalidateRuntimeGenerationAfterDispatchesAsync();
            }
            finally
            {
                await runtime.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task BoundSessionRequestDuringRelocation_GetsActorMovingTerminal_AndNeverEntersJournal()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(
                    actorRef,
                    "request",
                    "must-not-run",
                    requestId: 142,
                    flags: 1
                ),
                CancellationToken.None
            );

            Assert.Empty(state.Handoff.SnapshotFrames());
            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(reply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Error, decoded.Header.Kind);
            Assert.Equal("unavailable", decoded.Payload.Code);
        }
        finally
        {
            runtime.GetOrCreateActorState(actorRef.ActorId).Handoff.AbortCapture();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(SubmitResult.NotConnected)]
    [InlineData(SubmitResult.Terminated)]
    public async Task DirectNoBindTerminalReportsTerminalSubmitFailure(SubmitResult result)
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        var attempts = 0;
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(17),
            "direct-terminal",
            ZlinkStreamMetadata.Empty
        );
        try
        {
            var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
                await ZLinkActorBoundSessionRelay.SendReplyAsync(
                    runtime,
                    actorRef.ActorId,
                    actorRef,
                    RoutingId.From("source-node"),
                    RoutingId.From("source-session"),
                    requestId: 19,
                    flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    replyCapability: "reply-capability",
                    isNoBind: true,
                    requestHeader: header,
                    reply: ZLinkActorReply.FromError(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Actor is moving."
                        )
                    ),
                    cancellationToken: CancellationToken.None,
                    directReply: _ =>
                    {
                        Interlocked.Increment(ref attempts);
                        return result;
                    }
                )
            );

            Assert.Equal((ZlinkSubmitException.ErrorCode)(int)result, failure.Result);
            Assert.Equal(1, Volatile.Read(ref attempts));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSessionRequestWithExactFence_PreservesTheSessionReplyRouteInTheJournal()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var probe = RegisterProbeActor(runtime, actorRef);
            var handled = false;
            probe.OnRequest = () => handled = true;
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();
            var parts = CreateActorRequestParts(actorRef, "request", "captured", 142, 1).ToArray();
            var source = AcceptedRequestSource(parts[0].SourceNodeRid);
            var binding = new ZLinkActorBoundSessionHandoffFence(
                actorRef.ActorId,
                actorRef.Generation,
                parts[0].SourceSessionRid,
                "active-binding",
                17,
                19
            );
            var route = parts[0].RouteContext with
            {
                OperationId = new MeshOperationId(source.NodeGeneration, 29),
                IsBoundSessionRoute = true,
            };
            parts[0] = parts[0] with
            {
                SourceNodeGeneration = source.NodeGeneration,
                RequestSource = source,
                RouteContext = route,
                ApplicationMetadata = ZLinkActorBoundSessionHandoffMetadata.Encode(binding),
            };

            await DispatchEntryActorPartsAsync(runtime, parts, CancellationToken.None);

            var captured = Assert.Single(state.Handoff.SnapshotFrames());
            Assert.Equal(source, captured.RequestSource);
            Assert.Equal(source.NodeGeneration, captured.SourceNodeGeneration);
            Assert.Equal(source.NodeRid.ToBytes(), captured.SourceNodeRid);
            Assert.Equal(binding, captured.BoundSessionSource);
            Assert.Equal(route.OperationId, captured.RouteContext.OperationId);
            Assert.Equal(29UL, captured.RelocationReplyRouteId);
            Assert.Equal(142UL, captured.RequestId);
            Assert.False(handled);
            Assert.Empty(node.NoBindReplies);
            Assert.Empty(node.BoundSessionReplies);
        }
        finally
        {
            runtime.GetOrCreateActorState(actorRef.ActorId).Handoff.AbortCapture();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSessionOneWayWithoutExactFence_IsRejectedDuringRelocation()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            state.Handoff.BeginCapture();

            var parts = CreateActorRequestParts(
                actorRef,
                "request",
                "must-not-run",
                requestId: 0,
                flags: 0,
                kind: ZlinkStreamMessageKind.Send
            );
            await Assert.ThrowsAsync<ZLinkActorHandoffRejectedException>(() =>
                DispatchEntryActorPartsAsync(runtime, parts, CancellationToken.None).AsTask()
            );

            Assert.All(parts, part => Assert.True(MessageTestAssertions.IsDisposed(part.Message)));
            Assert.Empty(state.Handoff.SnapshotFrames());
            Assert.Empty(node.NoBindReplies);
            Assert.Empty(node.BoundSessionReplies);
        }
        finally
        {
            runtime.GetOrCreateActorState(actorRef.ActorId).Handoff.AbortCapture();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_HandoffReply_RelaysToTheNodeHoldingTheCompletion()
    {
        var node = new CapturingSpotNode { NoBindReplyAccepted = false };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            _ = RegisterProbeActor(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(
                    actorRef,
                    "request",
                    "handoff",
                    requestId: 46,
                    flags: 1,
                    sourceNodeRid: "caller-node",
                    sourceSessionRid: null
                ),
                CancellationToken.None
            );

            Assert.Empty(node.NoBindReplies);
            Assert.Equal(RoutingId.From("caller-node"), node.LastNodeSendTarget);
            Assert.Equal(SendFlags.None, node.LastNodeSendFlags);
            Assert.NotEmpty(node.LastNodeSendParts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Send_TokenlessBackpressure_IsUnavailableWithoutRetry()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await client.SendToActor(publicActor.ActorId, new ProbeRouteMessage("send")).Async()
            );

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Single(node.ActorSends);
            Assert.Equal(SendFlags.None, node.LastActorSendFlags);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Send_Uses_A_Router_Only_Spot_Node()
    {
        var node = new CapturingSpotNode { ActorSendAccepted = true };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);

            await client.SendToActor(publicActor.ActorId, new ProbeRouteMessage("send")).Async();

            Assert.Single(node.ActorSends);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Global_Spot_Send_Resolves_A_Ready_Store_Row_Without_MeshName()
    {
        var node = new CapturingSpotNode { SpotSendResult = SubmitResult.Ok };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeSpotRoute: true
        );
        try
        {
            await new ZLinkInstanceSpotSendCall<ProbeRouteMessage>(
                runtime,
                "spot-ready",
                new ProbeRouteMessage("send")
            ).Async();

            var sent = Assert.Single(node.SpotSends);
            Assert.Equal("spot-ready", sent.SpotId);
            Assert.Equal(RoutingId.From("spot-node"), sent.NodeRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Global_Spot_Request_Resolves_A_Ready_Store_Row_Without_MeshName()
    {
        var node = new CapturingSpotNode
        {
            SpotRequestHandler = parts =>
            {
                var requestHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
                return ZLinkEnvelopeCodec.EncodeParts(
                    requestHeader with
                    {
                        Kind = ZLinkMessageKind.Response,
                        MessageName = string.Empty,
                    },
                    new ProbeReply("reply"),
                    typeof(ProbeReply),
                    codecs: null
                );
            },
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeSpotRoute: true
        );
        try
        {
            var reply = await new ZLinkInstanceSpotRequestCall<ProbeRouteMessage>(
                runtime,
                "spot-ready",
                new ProbeRouteMessage("request")
            ).Async<ProbeReply>();

            Assert.Equal("reply", reply.Value);
            var requested = Assert.Single(node.SpotRequests);
            Assert.Equal("spot-ready", requested.SpotId);
            Assert.Equal(RoutingId.From("spot-node"), requested.NodeRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(RequestResult.NotFound, false)]
    [InlineData(RequestResult.NotConnected, false)]
    [InlineData(RequestResult.Conflict, false)]
    [InlineData(RequestResult.NotFound, true)]
    [InlineData(RequestResult.NotConnected, true)]
    [InlineData(RequestResult.Conflict, true)]
    public async Task Spot_Request_Preserves_First_Stale_Terminal_Without_Resubmit(
        RequestResult terminal,
        bool instanceIntent
    )
    {
        var node = new CapturingSpotNode
        {
            SpotRequestHandler = parts =>
                ZLinkEnvelopeCodec.EncodeParts(
                    ZLinkEnvelopeCodec.DecodeHeader(parts) with
                    {
                        Kind = ZLinkMessageKind.Response,
                        MessageName = string.Empty,
                    },
                    new ProbeReply("unexpected resubmit"),
                    typeof(ProbeReply),
                    codecs: null
                ),
        };
        node.SpotRequestResults.Enqueue(terminal);
        node.SpotRequestResults.Enqueue(RequestResult.Ok);
        var (runtime, _) = await CreateStartedRuntimeAsync(node, includeInstanceSpotRoute: true);
        try
        {
            var call = instanceIntent
                ? new ZLinkInstanceSpotRequestCall<ProbeRouteMessage>(
                    runtime,
                    new InstanceSpotIntentAddress(string.Empty, string.Empty, "spot-ready"),
                    new ProbeRouteMessage("request")
                )
                : new ZLinkInstanceSpotRequestCall<ProbeRouteMessage>(
                    runtime,
                    "spot-ready",
                    new ProbeRouteMessage("request")
                );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                call.Async<ProbeReply>().AsTask()
            );

            Assert.Equal(
                (ZlinkRequestException.ErrorCode)(int)terminal,
                Assert.IsType<ZlinkRequestException>(error.InnerException).Result
            );
            Assert.Single(node.SpotRequests);
            Assert.Equal(RequestResult.Ok, Assert.Single(node.SpotRequestResults));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, true)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, true)]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, false)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, false)]
    public async Task Spot_Request_Remote_Terminal_Invalidates_Once_Only_For_Framework_Origin(
        ZLinkFrameworkErrorKind kind,
        bool frameworkOrigin
    )
    {
        var origin = frameworkOrigin ? ZLinkErrorOrigin.Framework : ZLinkErrorOrigin.Application;
        var node = new CapturingSpotNode
        {
            SpotRequestHandler = parts =>
                [
                    ZLinkEnvelopeCodec.EncodeHeader(
                        ZLinkChannelReplyWriter.CreateErrorHeader(
                            "entry",
                            ZLinkEnvelopeCodec.DecodeHeader(parts),
                            new ZLinkFrameworkException(kind, "first remote terminal")
                            {
                                Origin = origin,
                            }
                        )
                    ),
                ],
        };
        var (runtime, _) = await CreateStartedRuntimeAsync(node, includeInstanceSpotRoute: true);
        try
        {
            var resolved = Assert.IsType<ZLinkResolvedSpotHandle>(
                await runtime.ResolveSpotHandleAsync("spot-ready", CancellationToken.None)
            );
            var invalidations = 0;
            var refreshes = 0;
            var handle = new ZLinkResolvedSpotHandle(
                resolved.Snapshot,
                1,
                _ =>
                {
                    refreshes++;
                    return ValueTask.FromResult<(ZLinkSpotHandleSnapshot Snapshot, ulong Version)?>(
                        null
                    );
                },
                () =>
                {
                    invalidations++;
                    return ValueTask.CompletedTask;
                }
            );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                new ZLinkRouteSpotRequestCall<ProbeRouteMessage>(
                    runtime,
                    handle,
                    new ProbeRouteMessage("request")
                )
                    .Async<ProbeReply>()
                    .AsTask()
            );

            Assert.Equal(kind, error.Kind);
            Assert.Equal(origin, error.Origin);
            Assert.Equal("first remote terminal", error.Message);
            Assert.Equal(frameworkOrigin ? 1 : 0, invalidations);
            Assert.Equal(0, refreshes);
            Assert.Single(node.SpotRequests);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Send_TargetNotFound_Invalidates_Only_The_Positive_Route()
    {
        var node = new CapturingSpotNode { ActorSendResult = SubmitResult.NotFound };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var client = new ZLinkActorClient(runtime);
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            Assert.NotNull(await rows.ResolveActorRowAsync(key));
            Assert.True(rows.HasCachedActorRoute(key));

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client.SendToActor(actor.ActorId, new ProbeRouteMessage("stale")).Async().AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);

            Assert.False(rows.HasCachedActorRoute(key));
            Assert.Single(node.ActorSends);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Send_TargetNotFound_Returns_When_ResolverLane_Is_Closed()
    {
        var node = new CapturingSpotNode { ActorSendResult = SubmitResult.NotFound };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            Assert.NotNull(await rows.ResolveActorRowAsync(key));
            node.BeforeActorSendAsync = () => rows.Lane.DisposeAsync().AsTask();

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                new ZLinkActorClient(runtime)
                    .SendToActor(actor.ActorId, new ProbeRouteMessage("stale"))
                    .Async()
                    .AsTask()
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            Assert.Single(node.ActorSends);
            Assert.Throws<ObjectDisposedException>(() => rows.Lane.RunAsync(() => { }));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Send_TargetNotFound_Preserves_Replaced_Route()
    {
        IZLinkLocationRepository? locationStore = null;
        var node = new CapturingSpotNode { ActorSendResult = SubmitResult.NotFound };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            locationStoreCapture: store => locationStore = store
        );
        try
        {
            var client = new ZLinkActorClient(runtime);
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            var oldRoute = Assert.IsType<ZLinkResolvedActorLocation>(
                await rows.ResolveActorRowAsync(key)
            );
            node.BeforeActorSendAsync = async () =>
            {
                await rows.InvalidateActorRouteAsync(key);
                var replacementRid = RoutingId.From("replacement-send-node");
                Assert.NotNull(
                    await AuthorityLocationTestFixture.PublishActorAsync(
                        locationStore!,
                        oldRoute with
                        {
                            ActorRef = new ActorRef(
                                actor.ActorId,
                                oldRoute.ActorRef.ObjectGeneration + 1,
                                oldRoute.MeshName,
                                replacementRid
                            ),
                            OwnerNodeRid = replacementRid,
                            OwnerNodeGeneration = oldRoute.OwnerNodeGeneration + 1,
                        },
                        replace: true
                    )
                );
                Assert.NotNull(await rows.ResolveActorRowAsync(key));
            };

            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client.SendToActor(actor.ActorId, new ProbeRouteMessage("stale")).Async().AsTask()
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            Assert.True(rows.HasCachedActorRoute(key));
            Assert.Equal(
                oldRoute.ActorRef.ObjectGeneration + 1,
                (await rows.ResolveActorRowAsync(key))!.ActorRef.ObjectGeneration
            );
            Assert.Single(node.ActorSends);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Diagnostics_Off_Actor_Send_Creates_Neither_Wire_Flow_Nor_Activity()
    {
        var node = new CapturingSpotNode { ActorSendAccepted = true };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Off
        );
        try
        {
            Assert.Equal(
                ZLinkDiagnosticsLevel.Off,
                runtime.Registration.DispatchOptions.Diagnostics.EffectiveLevel
            );
            Assert.Null(ZLinkFlowContext.Current);
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);

            await client.SendToActor(publicActor.ActorId, new ProbeRouteMessage("send")).Async();

            Assert.Null(ZLinkFlowContext.Current);
            var sentPacket = Assert.Single(node.ActorSends);
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(sentPacket.Parts[0]);
            Assert.Null(header.FlowId);
            Assert.Null(header.FlowOrigin);
            await Task.Yield();
            Assert.Empty(observer.Events);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Client_Request_Emits_Sent_And_Exactly_One_Success_Terminal()
    {
        var node = new CapturingSpotNode
        {
            ActorRequestHandler = parts =>
            {
                var requestHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                    parts[0].AsReadOnlyMemory()
                );
                var responseHeader = requestHeader with
                {
                    Kind = ZlinkStreamMessageKind.Response,
                    Name = string.Empty,
                };
                return
                [
                    Message.From(
                        ZLinkStreamFrameCodec.Encode(
                            ZLinkStreamProtocolDefaults.EncodeHeader(responseHeader).Span,
                            ZLinkEnvelopeCodec.EncodeJsonBytes(new ProbeReply("reply"))
                        )
                    ),
                ];
            },
        };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, observer);
        try
        {
            Assert.Null(ZLinkFlowContext.Current);
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);

            var reply = await client
                .RequestToActor(publicActor.ActorId, new ProbeRouteMessage("request"))
                .Async<ProbeReply>();

            Assert.Equal("reply", reply.Value);
            Assert.Null(ZLinkFlowContext.Current);
            var sentPacket = Assert.Single(node.ActorRequests);
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(sentPacket.Parts[0]);
            Assert.True(ZlinkStreamFlowId.IsValid(header.FlowId));
            Assert.Equal(ZlinkStreamFlowOrigin.Application, header.FlowOrigin);
            for (
                var attempt = 0;
                attempt < 100
                    && observer.Events.Count(flow =>
                        flow.ActorId == actor.ActorId && flow.Phase is "sent" or "reply_received"
                    ) < 2;
                attempt++
            )
                await Task.Delay(5);
            var events = observer
                .Events.Where(flow =>
                    flow.ActorId == actor.ActorId && flow.Phase is "sent" or "reply_received"
                )
                .ToArray();
            Assert.Equal(["sent", "reply_received"], events.Select(flow => flow.Phase));
            Assert.All(
                events,
                observed =>
                {
                    Assert.Equal("actor", observed.Surface);
                    Assert.Equal("request", observed.MessageKind);
                    Assert.Equal(header.FlowId, observed.FlowId);
                    Assert.Equal("application", observed.FlowOrigin);
                    Assert.Equal(header.CorrelationId, observed.CorrelationId);
                    Assert.Equal(actor.ActorId, observed.ActorId);
                    Assert.Equal("succeeded", observed.Outcome);
                }
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Request_Subtracts_Location_Read_From_Total_Timeout()
    {
        var node = new CapturingSpotNode
        {
            ActorRequestHandler = parts =>
            {
                var requestHeader = ZLinkStreamProtocolDefaults.DecodeHeader(
                    parts[0].AsReadOnlyMemory()
                );
                return
                [
                    Message.From(
                        ZLinkStreamFrameCodec.Encode(
                            ZLinkStreamProtocolDefaults
                                .EncodeHeader(
                                    requestHeader with
                                    {
                                        Kind = ZlinkStreamMessageKind.Response,
                                        Name = string.Empty,
                                    }
                                )
                                .Span,
                            ZLinkEnvelopeCodec.EncodeJsonBytes(new ProbeReply("reply"))
                        )
                    ),
                ];
            },
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner => new DelayedLocationProviderStore(
                inner,
                TimeSpan.FromMilliseconds(120)
            )
        );
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            await rows.InvalidateActorRouteAsync(new ZLinkActorLocationKey(actor.ActorId));
            var reply = await new ZLinkActorClient(runtime)
                .RequestToActor(actor.ActorId, new ProbeRouteMessage("request"))
                .Timeout(TimeSpan.FromMilliseconds(500))
                .Async<ProbeReply>();

            Assert.Equal("reply", reply.Value);
            Assert.InRange(
                node.LastActorRequestTimeout!.Value,
                TimeSpan.FromMilliseconds(200),
                TimeSpan.FromMilliseconds(450)
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    //  Origin values: 0 Unspecified (local failure), 1 Framework, 2 Application
    //  (the internal enum cannot appear in a public theory signature).
    [Theory]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, 1, true)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, 1, true)]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, 2, false)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, 2, false)]
    [InlineData(ZLinkFrameworkErrorKind.NotFound, 0, true)]
    [InlineData(ZLinkFrameworkErrorKind.Unavailable, 0, true)]
    [InlineData(ZLinkFrameworkErrorKind.Rejected, 1, false)]
    [InlineData(ZLinkFrameworkErrorKind.InternalFailure, 0, false)]
    public async Task Actor_Request_Stale_Route_Judgement_Uses_Cache_Effect(
        ZLinkFrameworkErrorKind kind,
        int origin,
        bool expectedInvalidation
    )
    {
        var failure = new ZLinkFrameworkException(kind, "actor route result")
        {
            Origin = (ZLinkErrorOrigin)origin,
        };
        var node = new CapturingSpotNode { ActorRequestHandler = _ => throw failure };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, includeActorFactory: false);
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            Assert.NotNull(await rows.ResolveActorRowAsync(key));
            Assert.True(rows.HasCachedActorRoute(key));

            IZLinkActorClient client = new ZLinkActorClient(runtime);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await client
                    .RequestToActor(actor.ActorId, new ProbeRouteMessage("request"))
                    .Async<ProbeReply>()
            );

            Assert.Same(failure, error);
            Assert.Equal(kind, error.Kind);
            Assert.Equal((ZLinkErrorOrigin)origin, error.Origin);
            Assert.Equal(!expectedInvalidation, rows.HasCachedActorRoute(key));
            Assert.Single(node.ActorRequests);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Request_Late_Stale_Physical_Failure_Invalidates_Matching_Route()
    {
        Message? delivered = null;
        var node = new CapturingSpotNode
        {
            LateActorReplyFactory = () => delivered = CreateStaleActorReply(),
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            Assert.NotNull(await rows.ResolveActorRowAsync(key));

            var timeout = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await new ZLinkActorClient(runtime)
                    .RequestToActor(actor.ActorId, new ProbeRouteMessage("request"))
                    .Timeout(TimeSpan.FromSeconds(1))
                    .Async<ProbeReply>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeout.Kind);
            Assert.True(rows.HasCachedActorRoute(key));

            node.DeliverLateActorReply();

            Assert.True(delivered is not null);
            Assert.True(MessageTestAssertions.IsDisposed(delivered!));
            Assert.False(rows.HasCachedActorRoute(key));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Route_Invalidation_Enqueues_From_ResolverLane()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            var route = Assert.IsType<ZLinkResolvedActorLocation>(
                await rows.ResolveActorRowAsync(key)
            );
            await rows.Lane.RunAsync(() =>
            {
                rows.InvalidateActorRoute(
                    key,
                    route.ActorRef,
                    route.OwnerNodeGeneration,
                    route.AuthorityOwnerGeneration,
                    (ulong)route.LeaseGeneration
                );
                return ValueTask.CompletedTask;
            });
            Assert.False(rows.HasCachedActorRoute(key));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Route_Invalidation_DoesNotBlock_AnotherLaneTurn()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        await using var callerLane = new ZLinkStateLane();
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            var route = Assert.IsType<ZLinkResolvedActorLocation>(
                await rows.ResolveActorRowAsync(key)
            );
            var resolverLane = rows.Lane;
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var release = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var resolverTurn = resolverLane.RunAsync(async () =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            });
            await entered.Task;
            try
            {
                await callerLane
                    .RunAsync(() =>
                        rows.InvalidateActorRoute(
                            key,
                            route.ActorRef,
                            route.OwnerNodeGeneration,
                            route.AuthorityOwnerGeneration,
                            (ulong)route.LeaseGeneration
                        )
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                release.TrySetResult();
                await resolverTurn;
            }

            Assert.False(rows.HasCachedActorRoute(key));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Actor_Request_Late_Stale_Physical_Failure_Preserves_Newer_Route()
    {
        IZLinkLocationRepository? locationStore = null;
        Message? delivered = null;
        var node = new CapturingSpotNode
        {
            LateActorReplyFactory = () => delivered = CreateStaleActorReply(),
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            locationStoreCapture: store => locationStore = store
        );
        try
        {
            var rows = runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
            var key = new ZLinkActorLocationKey(actor.ActorId);
            var oldRoute = Assert.IsType<ZLinkResolvedActorLocation>(
                await rows.ResolveActorRowAsync(key)
            );

            var timeout = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await new ZLinkActorClient(runtime)
                    .RequestToActor(actor.ActorId, new ProbeRouteMessage("request"))
                    .Timeout(TimeSpan.FromSeconds(1))
                    .Async<ProbeReply>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeout.Kind);

            await rows.InvalidateActorRouteAsync(key);
            var replacementRid = RoutingId.From("replacement-node");
            Assert.NotNull(
                await AuthorityLocationTestFixture.PublishActorAsync(
                    locationStore!,
                    oldRoute with
                    {
                        ActorRef = new ActorRef(
                            actor.ActorId,
                            oldRoute.ActorRef.ObjectGeneration + 1,
                            oldRoute.MeshName,
                            replacementRid
                        ),
                        OwnerNodeRid = replacementRid,
                        OwnerNodeGeneration = oldRoute.OwnerNodeGeneration + 1,
                    },
                    replace: true
                )
            );
            Assert.NotNull(await rows.ResolveActorRowAsync(key));
            Assert.True(rows.HasCachedActorRoute(key));

            node.DeliverLateActorReply();

            Assert.True(delivered is not null);
            Assert.True(MessageTestAssertions.IsDisposed(delivered!));
            Assert.True(rows.HasCachedActorRoute(key));
            Assert.Equal(
                oldRoute.ActorRef.ObjectGeneration + 1,
                (await rows.ResolveActorRowAsync(key))!.ActorRef.ObjectGeneration
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static Message CreateStaleActorReply()
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Error,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            string.Empty,
            ZlinkStreamMetadata.Empty
        );
        return Message.From(
            ZLinkStreamFrameCodec.Encode(
                ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
                "{\"code\":\"not_found\",\"message\":\"actor route is stale\"}"u8
            )
        );
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.Backpressured, "submission capacity is unavailable")]
    [InlineData(ZlinkSubmitException.ErrorCode.NotConnected, "target route is not connected")]
    public async Task Actor_Request_Preserves_Submit_Cause(
        ZlinkSubmitException.ErrorCode code,
        string expectedReason
    )
    {
        var failure = new ZlinkSubmitException(code);
        var node = new CapturingSpotNode { ActorRequestHandler = _ => throw failure };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await new ZLinkActorClient(runtime)
                    .RequestToActor(actor.ActorId, new ProbeRouteMessage("request"))
                    .Async<ProbeReply>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Contains(expectedReason, error.Message);
            Assert.Same(failure, error.InnerException);
            Assert.Single(node.ActorRequests);
            if (code == ZlinkSubmitException.ErrorCode.Backpressured)
                Assert.DoesNotContain("not connected", error.Message);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Retained_BoundSession_First_Application_Send_Creates_One_Wire_Flow_And_Emits_Sent()
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node, observer);
        try
        {
            runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                // The runtime's own node rid: a differing rid now means a
                // remote session node and takes the relay plane instead.
                RoutingId.From("entry-node"),
                RoutingId.From("session-rid"),
                ZLinkActorBoundSessionBindingToken.Native(RoutingId.From("session-rid")),
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 1,
                meshName: "entry",
                targetNodeGeneration: 1,
                ownerLeaseGeneration: 1,
                sessionOwnerNodeGeneration: 1
            );
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var retained = new ZLinkBoundSessionService(runtime).Create(state);
            Assert.Null(ZLinkFlowContext.Current);

            await retained.Send(new ProbeRouteMessage("push")).Async();

            Assert.Null(ZLinkFlowContext.Current);
            var boundPush = Assert.Single(node.BoundSessionReplies);
            var frame = Assert.Single(boundPush.Parts);
            var header = DecodeFrameHeader(frame);
            Assert.True(ZlinkStreamFlowId.IsValid(header.FlowId));
            Assert.Equal(ZlinkStreamFlowOrigin.Application, header.FlowOrigin);
            var sent = await observer.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal("sent", sent.Phase);
            Assert.Equal("stream", sent.Surface);
            Assert.Equal("send", sent.MessageKind);
            Assert.Equal(header.FlowId, sent.FlowId);
            Assert.Equal("application", sent.FlowOrigin);
            Assert.Equal(header.CorrelationId, sent.CorrelationId);
            Assert.Equal(actor.ActorId, sent.ActorId);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Retained_BoundSession_Preserves_The_Ambient_Lifecycle_Flow()
    {
        var node = new CapturingSpotNode();
        // Flow-correlation §4: flow IDs are carried only while message-flow
        // tracing is on with a provider, at Normal or Detailed.
        using var loggerFactory = CreateFlowTestLoggerFactory();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            loggerFactory: loggerFactory,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                RoutingId.From("entry-node"),
                RoutingId.From("session-rid"),
                ZLinkActorBoundSessionBindingToken.Native(RoutingId.From("session-rid")),
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 1,
                meshName: "entry",
                targetNodeGeneration: 1,
                ownerLeaseGeneration: 1,
                sessionOwnerNodeGeneration: 1
            );
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var retained = new ZLinkBoundSessionService(runtime).Create(state);
            using var lifecycle = ZLinkFlowContext.Enter(
                flowId: null,
                origin: null,
                captureEnabled: true,
                ZLinkFlowOrigin.Lifecycle
            );
            var root = Assert.IsType<ZLinkFlowValue>(ZLinkFlowContext.Current);

            await retained.Send(new ProbeRouteMessage("push")).Async();

            Assert.Equal(root, ZLinkFlowContext.Current);
            var boundPush = Assert.Single(node.BoundSessionReplies);
            var header = DecodeFrameHeader(Assert.Single(boundPush.Parts));
            Assert.Equal(root.FlowId, header.FlowId);
            // The connector enum uses ordinals 0..3 while ZLinkFlowOrigin carries the wire
            // values 1..4, so the two are compared by name, not by numeric cast.
            Assert.Equal(ZlinkStreamFlowOrigin.Lifecycle, header.FlowOrigin);
            Assert.Equal(ZLinkFlowOrigin.Lifecycle, root.Origin);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSession_Uses_BindingOwned_Async_Admission_Without_Framework_Retry()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = false };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                // The runtime's own node rid: a differing rid now means a
                // remote session node and takes the relay plane instead.
                RoutingId.From("entry-node"),
                RoutingId.From("session-rid"),
                ZLinkActorBoundSessionBindingToken.Native(RoutingId.From("session-rid")),
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 1,
                meshName: "entry",
                targetNodeGeneration: 1,
                ownerLeaseGeneration: 1,
                sessionOwnerNodeGeneration: 1
            );
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var retained = new ZLinkBoundSessionService(runtime).Create(state);

            var pending = retained.Send(new ProbeRouteMessage("queued")).Async().AsTask();
            Assert.Empty(node.BoundSessionReplies);

            runtime.BindActorSession(
                actor.ActorId,
                RoutingId.From("entry-node"),
                RoutingId.From("replacement-session-rid"),
                ZLinkActorBoundSessionBindingToken.Native(
                    RoutingId.From("replacement-session-rid")
                ),
                bindingGeneration: 2,
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 1,
                meshName: "entry",
                targetNodeGeneration: 1,
                ownerLeaseGeneration: 1,
                sessionOwnerNodeGeneration: 1
            );

            node.BoundSessionSendAccepted = true;
            node.CompleteBoundSessionAdmission();

            await pending;

            Assert.Single(node.BoundSessionReplies);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Equal((ulong)1, node.LastBoundSessionBindingGeneration);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSession_WaitsBeyondThreeDefaultTimeoutsAndCompletesOnce()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = false };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var retained = CreateNativeBoundSession(runtime, actor);

            var pending = retained.Send(new ProbeRouteMessage("pending")).Async().AsTask();
            await Task.Delay(TimeSpan.FromMilliseconds(3100));
            Assert.False(pending.IsCompleted);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionReplies);
            node.BoundSessionSendAccepted = true;
            node.CompleteBoundSessionAdmission();
            await pending.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Single(node.BoundSessionReplies);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSession_PendingCallRejectsDuplicateSubmission()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = false };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var retained = CreateNativeBoundSession(runtime, actor);
            var call = retained.Send(new ProbeRouteMessage("pending"));
            var pending = call.Async().AsTask();
            Assert.True(
                SpinWait.SpinUntil(
                    () => node.BoundSessionSendAttempts == 1,
                    TimeSpan.FromSeconds(2)
                )
            );

            var error = Assert.Throws<ZLinkFrameworkException>(() => call.Async());
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionReplies);
            node.BoundSessionSendAccepted = true;
            node.CompleteBoundSessionAdmission();
            await pending.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Single(node.BoundSessionReplies);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSession_ForceShutdown_CompletesOnce()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = false };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        var stopped = false;
        try
        {
            var retained = CreateNativeBoundSession(runtime, actor);
            var pending = retained.Send(new ProbeRouteMessage("shutdown")).Async().AsTask();
            Assert.True(
                SpinWait.SpinUntil(
                    () => node.BoundSessionSendAttempts == 1,
                    TimeSpan.FromSeconds(2)
                )
            );

            var stopping = runtime.ForceStopAsync(CancellationToken.None).AsTask();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await pending
            );
            await stopping;
            stopped = true;

            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionReplies);
        }
        finally
        {
            if (!stopped)
                await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Off_Host_Does_Not_Copy_An_Inbound_Flow_To_The_Next_Actor_Outbound()
    {
        // Spec 27 §4: at Off the runtime neither copies an inbound/ambient flow
        // onto the next message nor adds the two flow fields to the outbound
        // envelope. Only correlation_id survives Off.
        const string inboundFlowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var node = new CapturingSpotNode { ActorSendAccepted = true };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: ZLinkDiagnosticsLevel.Off
        );
        try
        {
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);
            using (ZLinkFlowContext.EnterExisting(inboundFlowId, ZLinkFlowOrigin.Application))
                await client
                    .SendToActor(publicActor.ActorId, new ProbeRouteMessage("relay"))
                    .Async();

            Assert.Null(ZLinkFlowContext.Current);
            var sentPacket = Assert.Single(node.ActorSends);
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(sentPacket.Parts[0]);
            Assert.Null(header.FlowId);
            Assert.Null(header.FlowOrigin);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Off_Host_Without_An_Ambient_Flow_Does_Not_Create_Actor_Wire_Flow()
    {
        var node = new CapturingSpotNode { ActorSendAccepted = true };
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: ZLinkDiagnosticsLevel.Off
        );
        try
        {
            var client = new ZLinkActorClient(runtime);
            var publicActor = new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid);

            Assert.Null(ZLinkFlowContext.Current);
            await client
                .SendToActor(publicActor.ActorId, new ProbeRouteMessage("off-no-flow"))
                .Async();

            Assert.Null(ZLinkFlowContext.Current);
            var sentPacket = Assert.Single(node.ActorSends);
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(sentPacket.Parts[0]);
            Assert.Null(header.FlowId);
            Assert.Null(header.FlowOrigin);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_BoundRequest_UsesBoundSession_AndBindsSession()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            BindExactLocalSession(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(actorRef, "request", "bound", requestId: 0, flags: 0),
                CancellationToken.None
            );

            Assert.Empty(node.NoBindReplies);
            var boundReply = Assert.Single(node.BoundSessionReplies);
            Assert.Equal(actorRef, boundReply.Actor);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Equal(1UL, node.LastBoundSessionBindingGeneration);
            Assert.True(runtime.TryGetActorBoundSession(actor.ActorId, out var boundSession));
            Assert.Equal(RoutingId.From("source-session"), boundSession.SessionRid);

            var decoded = DecodeReplyFrame<ProbeReply>(Assert.Single(boundReply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Response, decoded.Header.Kind);
            Assert.Equal("bound:actor-a", decoded.Payload.Value);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_BoundMissingHandler_RepliesWithAnErrorFrame()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            RegisterProbeActor(runtime, actorRef);
            BindExactLocalSession(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(
                    actorRef,
                    "missing-handler",
                    "missing",
                    requestId: 0,
                    flags: 0
                ),
                CancellationToken.None
            );

            var boundReply = Assert.Single(node.BoundSessionReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(boundReply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Error, decoded.Header.Kind);
            Assert.Equal("not_found", decoded.Payload.Code);
            Assert.Contains(
                "No Spot actor request handler",
                decoded.Payload.Message,
                StringComparison.Ordinal
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static void BindExactLocalSession(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actorRef
    )
    {
        runtime.BindActorSession(
            actorRef.ActorId,
            RoutingId.From("entry-node"),
            RoutingId.From("source-session"),
            ZLinkActorBoundSessionBindingToken.Native(RoutingId.From("source-session")),
            objectGeneration: actorRef.Generation,
            authorityOwnerGeneration: 1,
            meshName: "entry",
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 1
        );
    }

    [Theory]
    [InlineData("discard-reserved", "send", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("discard-reserved", "unreliable", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("discard-reserved", "disconnect", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("ownership-loss", "send", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("ownership-loss", "unreliable", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("ownership-loss", "disconnect", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("destroy", "send", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("destroy", "unreliable", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("destroy", "disconnect", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("live-unbound", "send", ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData("live-unbound", "unreliable", ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData("live-unbound", "disconnect", ZLinkFrameworkErrorKind.InvalidOperation)]
    public async Task Retained_BoundSession_After_Actor_Cleanup(
        string cleanup,
        string operation,
        ZLinkFrameworkErrorKind expected
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            if (cleanup != "live-unbound")
                BindExactLocalSession(runtime, actorRef);
            var retained = actor.Context.BoundSession;
            Assert.True(runtime.TryGetActorState(actorRef.ActorId, out var state));

            switch (cleanup)
            {
                case "discard-reserved":
                    await runtime.DiscardReservedActorAsync(actorRef.ActorId, actorRef.Generation);
                    break;
                case "ownership-loss":
                    await runtime.DeactivateActorOnOwnershipLossAsync(state);
                    break;
                case "destroy":
                    await runtime._actorSessionManager.DestroyActorAsync(actorRef.NodeRid, actor);
                    await ActorDestroyTerminal.WaitAsync(state);
                    break;
            }

            if (cleanup == "live-unbound")
                Assert.Empty(node.DestroyedActors);
            else
            {
                Assert.False(runtime.TryGetActorState(actorRef.ActorId, out _));
                Assert.Single(node.DestroyedActors);
            }
            await AssertBoundPushKindAsync(retained, operation, expected);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    internal static async Task AssertBoundPushKindAsync(
        IZLinkBoundSession session,
        string operation,
        ZLinkFrameworkErrorKind expected
    )
    {
        var failure = await Record.ExceptionAsync(() =>
            operation switch
            {
                "send" => session.Send(new ProbeRouteMessage("push")).Async().AsTask(),
                "unreliable" => session
                    .Send(new ProbeRouteMessage("push"))
                    .Unreliable(7)
                    .Async()
                    .AsTask(),
                "disconnect" => session.DisconnectAsync().AsTask(),
                _ => throw new ArgumentOutOfRangeException(nameof(operation)),
            }
        );
        Assert.True(
            failure is ZLinkFrameworkException error && error.Kind == expected,
            $"Expected {expected}; actual {((failure as ZLinkFrameworkException)?.Kind.ToString() ?? failure?.ToString() ?? "Success")}."
        );
    }

    private static IZLinkBoundSession CreateNativeBoundSession(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actor
    )
    {
        var sessionRid = RoutingId.From("bound-session-terminal");
        runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
        runtime.BindActorSession(
            actor.ActorId,
            RoutingId.From("entry-node"),
            sessionRid,
            ZLinkActorBoundSessionBindingToken.Native(sessionRid),
            objectGeneration: actor.Generation,
            authorityOwnerGeneration: 1,
            meshName: "entry",
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 1
        );
        Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
        return new ZLinkBoundSessionService(runtime).Create(state);
    }

    [Fact]
    public async Task EntrySpotActorDispatch_NoBindHandlerException_RepliesNoBindError()
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, observer);
        try
        {
            RegisterProbeActor(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(actorRef, "throw", "boom", requestId: 43, flags: 1),
                CancellationToken.None
            );

            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(reply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Error, decoded.Header.Kind);
            Assert.Equal("internal_failure", decoded.Payload.Code);
            Assert.Equal("The request failed.", decoded.Payload.Message);
            Assert.Empty(node.BoundSessionReplies);
            Assert.False(runtime.TryGetActorBoundSession(actorRef.ActorId, out _));

            var observed = await observer.WaitAsync("failed", TimeSpan.FromSeconds(2));
            Assert.Equal("failed", observed.Outcome);
            Assert.Equal("actor", observed.Surface);
            Assert.Equal("request", observed.MessageKind);
            Assert.Equal("handler_exception", observed.Reason);
            Assert.Equal("boom:boom", observed.ErrorMessage);
            Assert.Equal("reply_error", observed.Action);
            Assert.Equal("throw", observed.PacketName);
            Assert.Equal("actor-a", observed.ActorId);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_MalformedRequestPayload_ReportsPayloadDecodeFailure()
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, observer);
        try
        {
            RegisterProbeActor(runtime, actorRef);

            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(
                    actorRef,
                    "request",
                    "ignored",
                    requestId: 46,
                    flags: 1,
                    malformedPayload: true
                ),
                CancellationToken.None
            );

            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(reply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Error, decoded.Header.Kind);
            Assert.Equal("internal_failure", decoded.Payload.Code);
            Assert.Empty(node.BoundSessionReplies);

            var observed = await observer.WaitAsync("failed", TimeSpan.FromSeconds(2));
            Assert.Equal("actor", observed.Surface);
            Assert.Equal("request", observed.MessageKind);
            Assert.Equal("decode_error", observed.Reason);
            Assert.Equal("reply_error", observed.Action);
            Assert.Equal("request", observed.PacketName);
            Assert.Equal("actor-a", observed.ActorId);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_NoBindMissingActor_RepliesNoBindError()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            await DispatchEntryActorPartsAsync(
                runtime,
                CreateActorRequestParts(actorRef, "request", "missing", requestId: 44, flags: 1),
                CancellationToken.None
            );

            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ZLinkStreamWireError>(Assert.Single(reply.Parts));
            Assert.Equal(ZlinkStreamMessageKind.Error, decoded.Header.Kind);
            Assert.Contains("not available", decoded.Payload.Message, StringComparison.Ordinal);
            Assert.Empty(node.BoundSessionReplies);
            Assert.False(runtime.TryGetActorBoundSession(actorRef.ActorId, out _));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotActorDispatch_MalformedHeader_DisposesFrame_AndContinuesBatch()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        using var badHeader = Message.From([0x01, 0x02, 0x03]);
        using var badBody = Message.From("discarded-body");
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var validParts = CreateActorRequestParts(
                actorRef,
                "request",
                "ok",
                requestId: 45,
                flags: 1
            );
            var parts = new List<ZLinkBackendActorPart>
            {
                new(
                    actorRef,
                    RoutingId.From("source-node"),
                    RoutingId.From("source-session"),
                    44,
                    1,
                    badHeader,
                    true
                ),
                new(
                    actorRef,
                    RoutingId.From("source-node"),
                    RoutingId.From("source-session"),
                    44,
                    1,
                    badBody,
                    false
                ),
            };
            parts.AddRange(validParts);

            await DispatchEntryActorPartsAsync(runtime, parts, CancellationToken.None);

            Assert.True(MessageTestAssertions.IsDisposed(badHeader));
            Assert.True(MessageTestAssertions.IsDisposed(badBody));
            var reply = Assert.Single(node.NoBindReplies);
            var decoded = DecodeReplyFrame<ProbeReply>(Assert.Single(reply.Parts));
            Assert.Equal("ok:actor-a", decoded.Payload.Value);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotJoin_NotConnected_DisposesNativeReplyPartsBeforeRemoteFallback()
    {
        var node = new CapturingSpotNode();
        using var leakedPart = Message.From("not-connected-reply");
        node.EntrySpotJoinReplyParts = [leakedPart];
        node.EntrySpotJoinResult = new ZLinkBackendActorJoinEntrySpotResult(
            RequestResult.NotConnected,
            0,
            new ZLinkBackendActorRef(RoutingId.From("actor-node"), "actor-a", 1),
            RoutingId.From("remote-node"),
            "entry-spot",
            0,
            0
        );
        node.NodeRequestFailure = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            "The remote entry Spot route is unavailable."
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);

            var exception = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.JoinActorEntrySpotAsync(
                    RoutingId.From("remote-node"),
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, exception.Kind);
            Assert.True(MessageTestAssertions.IsDisposed(leakedPart));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalEntrySpotJoin_DestroyFromJoinedCallback_DefersNativeDestroyUntilCallbackReturns()
    {
        var callbackReturned = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var destroyStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDestroy = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var destroyObservedReturnedCallback = false;
        var node = new CapturingSpotNode
        {
            DestroyHandler = async (_, cancellationToken) =>
            {
                destroyObservedReturnedCallback = callbackReturned.Task.IsCompleted;
                destroyStarted.TrySetResult();
                await releaseDestroy.Task.WaitAsync(cancellationToken);
            },
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        runtime.Services.GetRequiredService<LocalEntryJoinProbe>().JoinedHandler = async (
            context,
            actor,
            cancellationToken
        ) =>
        {
            await context.DestroyActorAsync(actor, cancellationToken);
            callbackReturned.TrySetResult();
        };
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            // Only an Actor that returns from a User Spot runs the Entry Spot callback.
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                value => value.SpotId == created.Spot.SpotId
            );
            await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            var join = runtime
                .JoinActorEntrySpotAsync(
                    RoutingId.From("entry-node"),
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
                .AsTask();

            await destroyStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(
                destroyObservedReturnedCallback,
                "Native destroy started while the local Entry Spot joined callback still owned the Actor lifecycle."
            );
            releaseDestroy.TrySetResult();
            await join.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            releaseDestroy.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EntryReturn_SourceLeaveDoesNotBlockJoined(bool failLeave)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseJoined = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        var probe = runtime.Services.GetRequiredService<LocalEntryJoinProbe>();
        var leaveCount = 0;
        probe.LeaveHandler = async ct =>
        {
            Interlocked.Increment(ref leaveCount);
            entered.TrySetResult();
            await release.Task.WaitAsync(ct);
            left.TrySetResult();
            if (failLeave)
                throw new InvalidOperationException("source leave failure");
        };
        probe.JoinedHandler = async (_, _, ct) =>
        {
            joined.TrySetResult();
            await releaseJoined.Task.WaitAsync(ct);
        };
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                value => value.SpotId == created.Spot.SpotId
            );
            await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                actor.Context.JoinEntrySpot(ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
            await joined.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(actor.JoinCompletion.Task.IsCompleted);
            // OnLeaveActor follows OnJoinedActor.
            Assert.False(entered.Task.IsCompleted);
            releaseJoined.TrySetResult();
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(2))
            );
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(left.Task.IsCompleted);
            Assert.Null(runtime.GetOrCreateActorState(actorRef.ActorId).LiveActivation);
            release.TrySetResult();
            await left.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, leaveCount);
        }
        finally
        {
            release.TrySetResult();
            releaseJoined.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntryReturn_ActorQueueWaitDoesNotOwnEntryGate()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot)
        );
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        Task? owner = null;
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            owner = runtime
                .GetOrCreateActorState(actorRef.ActorId)
                .ExecuteLifecycleAsync(
                    async ct =>
                    {
                        entered.TrySetResult();
                        await release.Task.WaitAsync(ct);
                    },
                    cancellation.Token
                )
                .AsTask();
            await entered.Task;
            var join = runtime
                .JoinActorEntrySpotAsync(
                    RoutingId.From("entry-node"),
                    actor,
                    ZLinkMessage.Empty,
                    cancellation.Token
                )
                .AsTask();
            var entry = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            Assert.True(
                entry.TryResolveActorDisconnected(typeof(ProbeActor), out var disconnected)
            );
            // This record must progress while the preceding Actor record is blocked.
            await entry
                .InvokeActorDisconnectedAsync(disconnected!, actor, cancellation.Token)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(2));
            release.TrySetResult();
            await owner;
            await join.WaitAsync(TimeSpan.FromSeconds(2));
        }
        finally
        {
            release.TrySetResult();
            cancellation.Cancel();
            if (owner is not null)
                await owner;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkDiagnosticsLevel.Off)]
    [InlineData(ZLinkDiagnosticsLevel.Normal)]
    public async Task EntryReturn_ThreeMembersDestroyAndSourceCloseWithoutHostCancellation(
        ZLinkDiagnosticsLevel level
    )
    {
        var sourceEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSource = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: observer,
            messageFlowMode: level,
            entrySpotType: typeof(LocalJoinProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        var probe = runtime.Services.GetRequiredService<LocalEntryJoinProbe>();
        var leftCount = 0;
        var allLeft = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                value => value.SpotId == created.Spot.SpotId
            );
            var actors = new List<ProbeActor>();
            foreach (var actorId in new[] { actorRef.ActorId, "player-2", "observer" })
            {
                var memberRef = actorRef with { ActorId = actorId };
                if (actorId != actorRef.ActorId)
                    memberRef = await CreateTrackedLocalActorOwnershipAsync(
                        runtime.Services.GetRequiredService<ZLinkLocationRuntime>().Store,
                        runtime.Services.GetRequiredService<ZLinkLocationRuntime>().OwnerToken,
                        runtime
                            .Services.GetRequiredService<ZLinkLocationLifecycle>()
                            .ActorOwnership,
                        memberRef,
                        CancellationToken.None
                    );
                var actor = RegisterProbeActor(runtime, memberRef);
                await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
                actors.Add(actor);
            }
            probe.LeaveHandler = async ct =>
            {
                sourceEntered.TrySetResult();
                await releaseSource.Task.WaitAsync(ct);
                if (Interlocked.Increment(ref leftCount) == actors.Count)
                {
                    allLeft.TrySetResult();
                }
            };
            probe.JoinedHandler = async (context, actor, ct) =>
                await context.DestroyActorAsync(actor, ct);
            var states = actors
                .Select(actor => runtime.GetOrCreateActorState(actor.Context.ActorId))
                .ToArray();
            var joins = actors
                .Select(actor =>
                    runtime
                        .JoinActorEntrySpotAsync(
                            RoutingId.From("entry-node"),
                            actor,
                            ZLinkMessage.Empty,
                            CancellationToken.None
                        )
                        .AsTask()
                )
                .ToArray();
            await sourceEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Execution gate §2/§7/§13 and membership §4.1 do not order all
            // members' Join turns before the first source OnLeaveActor turn.
            // Release that callback independently of the remaining Join completions.
            releaseSource.TrySetResult();
            var results = await Task.WhenAll(joins).WaitAsync(TimeSpan.FromSeconds(2));
            Assert.All(results, result => Assert.IsType<ZLinkActorJoinResult.Accepted>(result));
            // Close is submitted outside the source lifecycle callbacks (execution gate §6).
            await allLeft.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(
                await runtime.CloseAsync(created.Spot).AsTask().WaitAsync(TimeSpan.FromSeconds(5))
            );
            foreach (var actor in actors)
                await runtime.DestroyActorAsync(
                    RoutingId.From("entry-node"),
                    actor,
                    CancellationToken.None
                );
            foreach (var state in states)
                await ActorDestroyTerminal.WaitAsync(state);
            Assert.Equal(3, leftCount);
            Assert.Equal(3, node.DestroyedActors.Count);
            Assert.All(states, state => Assert.Null(state.Actor));
        }
        finally
        {
            releaseSource.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalEntrySpotJoin_MissingActivation_DoesNotCreateANativeActor()
    {
        var node = new CapturingSpotNode();
        ConfigureNotConnectedEntryJoin(node);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            includeEntrySpotActivation: false
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.JoinActorEntrySpotAsync(
                    RoutingId.From("entry-node"),
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, failure.Kind);
            Assert.Empty(node.CreatedActors);
            Assert.Empty(node.DestroyedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalEntrySpotJoin_IgnoresConcreteOnActorJoinFailure()
    {
        var node = new CapturingSpotNode();
        ConfigureNotConnectedEntryJoin(node);
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot)
        );
        var calls = 0;
        runtime.Services.GetRequiredService<LocalEntryJoinProbe>().Handler = _ =>
        {
            calls++;
            return ValueTask.FromException<ZLinkSpotActorJoinResult>(
                new InvalidOperationException("admission failed")
            );
        };
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);

            var result = await runtime.JoinActorEntrySpotAsync(
                RoutingId.From("entry-node"),
                actor,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
            Assert.Equal(0, calls);
            Assert.Single(node.CreatedActors);
            Assert.Empty(node.DestroyedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalEntrySpotJoin_PreExistingNativeActor_IsNeverDestroyed()
    {
        var node = new CapturingSpotNode();
        ConfigureNotConnectedEntryJoin(node);
        var existing = new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-a", 7);
        node.ActorLookupResult = existing;
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot)
        );
        runtime.Services.GetRequiredService<LocalEntryJoinProbe>().Handler = _ =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);

            var result = await runtime.JoinActorEntrySpotAsync(
                RoutingId.From("entry-node"),
                actor,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            var accepted = Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
            Assert.Equal(existing.ToNative("entry"), accepted.Actor);
            Assert.Empty(node.CreatedActors);
            Assert.Empty(node.DestroyedActors);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task NativeEntrySpotJoin_LateReplyAfterCancellation_IsDisposed()
    {
        var node = new CapturingSpotNode { DeferEntrySpotJoinCallback = true };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        using var cancellation = new CancellationTokenSource();
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var join = runtime
                .JoinActorEntrySpotAsync(
                    RoutingId.From("remote-node"),
                    actor,
                    ZLinkMessage.Empty,
                    cancellation.Token
                )
                .AsTask();
            Assert.True(
                SpinWait.SpinUntil(
                    () => node.DeferredEntrySpotJoinCallback is not null,
                    TimeSpan.FromSeconds(5)
                )
            );

            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => join);

            using var lateReply = Message.From("late-entry-reply");
            node.DeferredEntrySpotJoinCallback!(
                new ZLinkBackendActorJoinEntrySpotResult(
                    RequestResult.Ok,
                    0,
                    actorRef,
                    RoutingId.From("remote-node"),
                    "entry-spot",
                    0,
                    0
                ),
                [lateReply]
            );
            Assert.True(MessageTestAssertions.IsDisposed(lateReply));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task NativeUserSpotJoin_LateReplyAfterCancellation_IsDisposed()
    {
        var node = new CapturingSpotNode { DeferActorJoinCallback = true };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, includeJoinTarget: true);
        using var cancellation = new CancellationTokenSource();
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<JoinTargetSpot>();
            var activation = GetSpotActivation(runtime, target.Spot.SpotId);
            var joiner = new ZLinkNativeActorJoinOperation(
                runtime,
                runtime.Registration,
                runtime.GetOrCreateActorState
            );
            var join = joiner
                .JoinAsync(
                    actor,
                    actorRef,
                    node,
                    activation.NodeRid,
                    activation.SpotId,
                    activation.ChannelName,
                    ZLinkMessage.Empty,
                    cancellation.Token
                )
                .AsTask();
            Assert.True(
                SpinWait.SpinUntil(
                    () => node.DeferredActorJoinCallback is not null,
                    TimeSpan.FromSeconds(5)
                )
            );

            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => join);

            using var lateReply = Message.From("late-user-spot-reply");
            node.DeferredActorJoinCallback!(
                new ZLinkBackendActorJoinResult(
                    RequestResult.Ok,
                    0,
                    actorRef,
                    target.Spot.SpotId,
                    0,
                    0
                ),
                [lateReply]
            );
            Assert.True(MessageTestAssertions.IsDisposed(lateReply));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    public static IEnumerable<object[]> EntryJoinAdmissionAttempts() =>
        Enumerable
            .Range(0, 1)
            .SelectMany(attempt =>
                Enumerable.Range(0, 4).Select(mode => new object[] { attempt, mode })
            );

    [Theory]
    [MemberData(nameof(EntryJoinAdmissionAttempts))]
    public async Task EntryJoinAdmission_ParksArrivalBeforeRestore_ThenMigratesOrCleansUp(
        int attempt,
        int mode
    )
    {
        var node = new CapturingSpotNode();
        IZLinkLocationRepository store = null!;
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            observer,
            locationStoreCapture: value => store = value
        );
        try
        {
            var actorId = $"prewarm-actor-{attempt}";
            var handoffId = $"prewarm-handoff-{attempt}";
            var sourceNodeRid = RoutingId.From("prewarm-source");
            var authority = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishActorAsync(
                    store,
                    InMemoryLocationStoreTests.Actor("entry-spot-dispatch-owner", actorId) with
                    {
                        MeshName = "entry",
                        ActorType = "probe",
                        ActorRef = new ActorRef(actorId, 1, "entry", sourceNodeRid),
                        OwnerNodeRid = sourceNodeRid,
                        OwnerNodeGeneration = 1,
                    }
                )
            );
            var actorGeneration = authority.ObjectGeneration;
            var entry = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            if (mode == 3)
                runtime.DrainAdmission.ClaimShutdown();
            var admission = await runtime.AdmitRoutedActorJoinAsync(
                entry.SpotId,
                new ZLinkRemoteActorAdmissionRequest(
                    actorId,
                    "probe",
                    "source-spot",
                    sourceNodeRid.ToBytes().ToArray(),
                    "application/json",
                    [],
                    handoffId,
                    DateTimeOffset.UtcNow.AddSeconds(mode == 2 ? 1 : 30).ToUnixTimeMilliseconds(),
                    actorGeneration,
                    authority.AuthorityOwnerGeneration,
                    1,
                    entry.ObjectGeneration,
                    node.MeshStatus().LifecycleGeneration
                ),
                "entry"
            );
            var actorRef = new ZLinkBackendActorRef(node.RoutingId, actorId, actorGeneration);
            if (mode == 3)
            {
                Assert.False(admission.Accepted);
                using var rejectedFrame = CreateRelocationRequestFrame(
                    actorRef,
                    sourceNodeRid,
                    requestId: 501,
                    directReply: _ => SubmitResult.Ok
                );
                Assert.False(runtime.TryParkActorJoinPrewarmIngress(rejectedFrame));
                return;
            }
            Assert.True(admission.Accepted);
            Assert.True(admission.ReceiveChunkLimitBytes > 0);
            var reply = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var earlyFrame = CreateRelocationRequestFrame(
                actorRef,
                sourceNodeRid,
                requestId: 501,
                directReply: messages =>
                {
                    reply.TrySetResult();
                    ZLinkMessageParts.DisposeAll(messages);
                    return SubmitResult.Ok;
                }
            );
            await new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            ).DispatchAsync(new ZLinkSpotActorFrameBatch([earlyFrame]), CancellationToken.None);

            var actorState = runtime.GetOrCreateActorState(actorId);
            Assert.Null(actorState.Actor);
            Assert.False(
                reply.Task.IsCompleted,
                "Entry Join admission must park an arrival before Restore instead of replying NotFound"
            );
            Assert.DoesNotContain(observer.Events, flow => flow.Outcome == "failed");
            if (mode != 0)
            {
                if (mode == 1)
                    await runtime.AbortRoutedActorJoinAdmissionAsync(
                        entry.SpotId,
                        new ZLinkRemoteActorAdmissionAbortRequest(
                            actorId,
                            handoffId,
                            admission.ReservationToken
                        ),
                        CancellationToken.None
                    );
                await reply.Task.WaitAsync(TimeSpan.FromSeconds(5));
                using var laterFrame = CreateRelocationRequestFrame(
                    actorRef,
                    sourceNodeRid,
                    requestId: 502,
                    directReply: _ => SubmitResult.Ok
                );
                Assert.False(runtime.TryParkActorJoinPrewarmIngress(laterFrame));
                Assert.Null(actorState.Actor);
                return;
            }
            var request = PrewarmJoinRequest(handoffId, actorId, actorGeneration) with
            {
                ActorType = "probe",
                SourceNodeRid = sourceNodeRid.ToBytes().ToArray(),
                ActorAuthorityOwnerGeneration = authority.AuthorityOwnerGeneration,
            };
            Assert.True(actorState.Handoff.Import(request, out _));
            Assert.True(runtime.CompleteActorJoinPrewarmMigration(handoffId, actorState));
            var replay = actorState.Handoff.PrepareImportedReplay([]);
            Assert.Equal("request", Encoding.UTF8.GetString(Assert.Single(replay).Body));
        }
        finally
        {
            _output.WriteLine(JsonSerializer.Serialize(observer.Events));
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorJoinPrewarmSupersession_DoesNotWaitForUnrelatedTargetAttemptGate()
    {
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        ZLinkStandaloneActorRelocationRuntime.AttemptSlotLease? targetAttemptLease = null;
        Task? targetAttemptRun = null;
        TaskCompletionSource? releaseTargetAttempt = null;
        try
        {
            var owner = runtime.StandaloneActorRelocationRuntime;
            var key = new ZLinkStandaloneActorRelocationRuntime.AttemptKey(11, 12, 1);
            var lease = owner.AcquireTargetAttempt(key);
            targetAttemptLease = lease;
            var slot = lease.Slot;
            var targetAttemptStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            releaseTargetAttempt = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Func<ValueTask> holdTargetAttempt = () =>
            {
                targetAttemptStarted.TrySetResult();
                return new ValueTask(releaseTargetAttempt.Task);
            };
            targetAttemptRun = slot.RunAsync(holdTargetAttempt).AsTask();
            await targetAttemptStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));

            using var deadline = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            await owner.AbortSupersededRoutedActorJoinPreparationAsync(
                "different-actor",
                actorGeneration: 42,
                newerHandoffId: "newer-handoff",
                deadline.Token
            );
        }
        finally
        {
            releaseTargetAttempt?.TrySetResult();
            if (targetAttemptRun is not null)
                await targetAttemptRun;
            targetAttemptLease?.Dispose();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorJoinPrewarmIngress_WithoutRegistration_ArrivalIsTreatedAsNotFound()
    {
        //  Disable-check: the same arrival, dispatched to the same
        //  not-yet-existing ActorId but with no RegisterActorJoinPrewarm
        //  call first — as if the prewarm mechanism were absent —
        //  reproduces the pre-fix behavior. This is what makes the
        //  companion test above meaningful: removing the registration
        //  call flips this assertion, so the mechanism is what the
        //  passing test above actually exercises.
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(node);
        try
        {
            const string actorId = "prewarm-actor-disabled";
            const ulong actorGeneration = 4;
            var sourceNodeRid = RoutingId.From("prewarm-source");
            var repliedWithError = false;
            Func<IReadOnlyList<Message>, SubmitResult> directReply = messages =>
            {
                repliedWithError = true;
                foreach (var message in messages)
                    message.Dispose();
                return SubmitResult.Ok;
            };
            var actorRef = new ZLinkBackendActorRef(
                RoutingId.From("prewarm-target"),
                actorId,
                actorGeneration
            );
            var frame = CreateRelocationRequestFrame(
                actorRef,
                sourceNodeRid,
                requestId: 502,
                directReply
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );

            await pipeline.DispatchAsync(
                new ZLinkSpotActorFrameBatch([frame]),
                CancellationToken.None
            );

            Assert.True(
                repliedWithError,
                "without a prewarm registration the arrival must fall back to the pre-fix NotFound/stale reply"
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static ZLinkRemoteActorJoinRequest PrewarmJoinRequest(
        string handoffId,
        string actorId,
        ulong actorGeneration
    ) =>
        new(
            actorId,
            "warrior",
            handoffId,
            null,
            null,
            "application/json",
            "root-1",
            7,
            Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            1,
            new byte[32],
            "application/json",
            [],
            [],
            "source-spot",
            [2],
            actorGeneration,
            1
        );

    [Fact]
    public async Task ActorRemoteJoiner_InternalDeadline_MapsToTypedDeadlineExceeded()
    {
        var time = new ControllableTimeProvider();
        var timeout = TimeSpan.FromMilliseconds(20);
        var operation = ZLinkActorRemoteJoiner
            .ExecuteWithDeadlineAsync(
                async cancellationToken =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                    return 0;
                },
                timeout,
                CancellationToken.None,
                time
            )
            .AsTask();
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.False(operation.IsCompleted);
        time.AdvanceMonotonic(timeout);
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => operation);

        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task ActorRemoteJoiner_CallerCancellation_RemainsCancellation()
    {
        var time = new ControllableTimeProvider();
        using var caller = new CancellationTokenSource();
        var operation = ZLinkActorRemoteJoiner
            .ExecuteWithDeadlineAsync(
                async cancellationToken =>
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                    return 0;
                },
                TimeSpan.FromMilliseconds(20),
                caller.Token,
                time
            )
            .AsTask();
        Assert.Equal(1, time.ActiveTimerCount);
        caller.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => operation);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task NativeActorJoinCompletion_NormalWinnerRetainsReplyOwnershipForDecoder()
    {
        using var completion = new ZLinkNativeReplyCompletion<int>(CancellationToken.None);
        using var reply = Message.From("normal-reply");

        completion.Complete(7, [reply]);
        var result = await completion.Task;

        Assert.Equal(7, result.Result);
        Assert.Same(reply, Assert.Single(result.Reply));
        Assert.Equal("normal-reply", System.Text.Encoding.UTF8.GetString(reply.AsReadOnlySpan()));
    }

    [Fact]
    public async Task NativeUserSpotJoin_BackendThrow_DisposesRequestPartsAndPreservesException()
    {
        var failure = new InvalidOperationException("native join submit failed");
        var node = new CapturingSpotNode { ActorJoinSubmitFailure = failure };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, includeJoinTarget: true);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<JoinTargetSpot>();
            var activation = GetSpotActivation(runtime, target.Spot.SpotId);
            var joiner = new ZLinkNativeActorJoinOperation(
                runtime,
                runtime.Registration,
                runtime.GetOrCreateActorState
            );

            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await joiner.JoinAsync(
                    actor,
                    actorRef,
                    node,
                    activation.NodeRid,
                    activation.SpotId,
                    activation.ChannelName,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );

            Assert.Same(failure, thrown);
            var submitted = Assert.IsAssignableFrom<IReadOnlyList<Message>>(
                node.ActorJoinSubmittedParts
            );
            Assert.NotEmpty(submitted);
            Assert.All(submitted, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task NativeUserSpotJoin_SubmitRejection_MapsNotFoundAndDisposesRequestParts()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, includeJoinTarget: true);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<JoinTargetSpot>();
            var activation = GetSpotActivation(runtime, target.Spot.SpotId);
            var joiner = new ZLinkNativeActorJoinOperation(
                runtime,
                runtime.Registration,
                runtime.GetOrCreateActorState
            );

            var thrown = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await joiner.JoinAsync(
                    actor,
                    actorRef,
                    node,
                    activation.NodeRid,
                    activation.SpotId,
                    activation.ChannelName,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, thrown.Kind);
            var submitted = Assert.IsAssignableFrom<IReadOnlyList<Message>>(
                node.ActorJoinSubmittedParts
            );
            Assert.NotEmpty(submitted);
            Assert.All(submitted, part => Assert.True(MessageTestAssertions.IsDisposed(part)));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task NativeActorJoin_Records_Target_Node_As_SourceRid_Without_PeerRid()
    {
        using var observer = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        ZLinkEnvelopeHeader? requestHeader = null;
        ZLinkEnvelopeHeader? replyHeader = null;
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            observer,
            includeJoinTarget: true
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<JoinTargetSpot>();
            node.ActorJoinHandler = parts =>
            {
                var decodedRequestHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
                requestHeader = decodedRequestHeader;
                var targetActor = new ZLinkBackendActorRef(
                    RoutingId.From("joined-node"),
                    actor.ActorId,
                    actorRef.Generation
                );
                var result = new ZLinkBackendActorJoinResult(
                    RequestResult.Ok,
                    0,
                    targetActor,
                    created.Spot.SpotId,
                    1,
                    0
                );
                var reply = ZLinkSpotReplyEnvelope.EncodeActorJoinReplyParts(
                    "entry-channel",
                    decodedRequestHeader.MessageName,
                    ZLinkMessage.From("accepted"),
                    typeof(ZLinkMessage),
                    runtime.Registration.Codecs
                );
                replyHeader = ZLinkEnvelopeCodec.DecodeHeader(reply);
                return (result, reply);
            };
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            var joiner = new ZLinkNativeActorJoinOperation(
                runtime,
                runtime.Registration,
                runtime.GetOrCreateActorState
            );

            Assert.Null(ZLinkFlowContext.Current);
            var result = await joiner.JoinAsync(
                actor,
                actorRef,
                node,
                activation.NodeRid,
                activation.SpotId,
                activation.ChannelName,
                ZLinkMessage.From("join"),
                CancellationToken.None
            );

            Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
            Assert.Null(ZLinkFlowContext.Current);
            var capturedRequestHeader = Assert.IsType<ZLinkEnvelopeHeader>(requestHeader);
            var capturedReplyHeader = Assert.IsType<ZLinkEnvelopeHeader>(replyHeader);
            Assert.Equal(ZLinkMessageKind.Command, capturedRequestHeader.Kind);
            Assert.Equal(ZLinkMessageKind.Command, capturedReplyHeader.Kind);
            Assert.True(ZlinkStreamFlowId.IsValid(capturedRequestHeader.FlowId));
            Assert.Equal(ZLinkFlowOrigin.Application, capturedRequestHeader.FlowOrigin);
            Assert.Equal(capturedRequestHeader.FlowId, capturedReplyHeader.FlowId);
            Assert.Equal(capturedRequestHeader.FlowOrigin, capturedReplyHeader.FlowOrigin);
            Assert.Null(capturedRequestHeader.CorrelationId);
            Assert.Null(capturedReplyHeader.CorrelationId);
            for (
                var attempt = 0;
                attempt < 100
                    && observer.Events.Count(flow => flow.Phase is "sent" or "reply_received") < 2;
                attempt++
            )
                await Task.Delay(5);
            var flowEvents = observer
                .Events.Where(flow => flow.Phase is "sent" or "reply_received")
                .ToArray();
            Assert.Equal(2, flowEvents.Length);
            Assert.Equal(["sent", "reply_received"], flowEvents.Select(flow => flow.Phase));
            Assert.All(
                flowEvents,
                flow =>
                {
                    Assert.Equal(node.LastActorJoinTargetNodeRid.ToString(), flow.SourceRid);
                    Assert.Null(flow.TargetRid);
                    Assert.Equal(created.Spot.SpotId.ToString(), flow.SpotId);
                    Assert.Equal(actor.ActorId, flow.ActorId);
                    Assert.Equal(capturedRequestHeader.FlowId, flow.FlowId);
                    Assert.Equal("application", flow.FlowOrigin);
                    Assert.Null(flow.CorrelationId);
                }
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ActorJoinDispatcher_SinglePartRequiresTypedWrapper(bool validWrapper)
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: observer,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var spot = new ActorJoinFlowProbeSpot();
            var actorJoins = new ZLinkSpotActorJoinRegistry();
            actorJoins.Bind(spot);
            var actors = new ZLinkSpotActorMembership();
            actors.Add(actor);
            await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(
                runtime.Services
            );
            var invoker = new ZLinkSpotHandlerInvoker(
                handlerInstances,
                spot,
                runtime.Registration.Codecs,
                ZLinkStreamProtocolDefaults.CreateLz4CompressionCodec()
            );
            var nativeSpot = new CapturingSpot();
            var dispatcher = new ZLinkSpotActorJoinDispatcher(
                runtime,
                nativeSpot,
                "join-channel",
                actorJoins,
                actors,
                () => invoker
            );
            byte[] payload = [0, 127, 255];
            using var part = validWrapper
                ? ZLinkEnvelopeCodec.EncodePart(
                    new ZLinkActorJoinSinglePartEnvelope(
                        ActorJoinFlowProbeSpot.RawContentType,
                        payload
                    )
                )
                : Message.From("\"unwrapped-join-request\"");
            var request = new ZLinkBackendActorJoinRequest(
                actorRef,
                actorRef,
                RoutingId.From("source-node"),
                "target-spot",
                1,
                part,
                [part]
            );
            await dispatcher.DispatchAsync(request, CancellationToken.None);
            if (validWrapper)
            {
                Assert.Equal(0, nativeSpot.ActorJoinResultCode);
                Assert.Equal(1, spot.JoinCalls);
                Assert.Equal(payload, spot.ObservedRawRequest);
            }
            else
            {
                Assert.Equal(1, nativeSpot.ActorJoinResultCode);
                Assert.Equal(0, spot.JoinCalls);
                var observed = await observer.WaitAsync("failed", TimeSpan.FromSeconds(2));
                Assert.Equal("decode_error", observed.Reason);
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ActorJoinDispatcher_Preserves_Wire_Flow_Through_Handler_And_Reply()
    {
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var node = new CapturingSpotNode();
        // Flow-correlation §4: flow IDs are carried only while message-flow
        // tracing is on with a provider, at Normal or Detailed.
        using var loggerFactory = CreateFlowTestLoggerFactory();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            loggerFactory: loggerFactory,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var spot = new ActorJoinFlowProbeSpot();
            var actorJoins = new ZLinkSpotActorJoinRegistry();
            actorJoins.Bind(spot);
            var actors = new ZLinkSpotActorMembership();
            actors.Add(actor);
            await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(
                runtime.Services
            );
            var invoker = new ZLinkSpotHandlerInvoker(
                handlerInstances,
                spot,
                runtime.Registration.Codecs,
                ZLinkStreamProtocolDefaults.CreateLz4CompressionCodec()
            );
            var nativeSpot = new CapturingSpot();
            var dispatcher = new ZLinkSpotActorJoinDispatcher(
                runtime,
                nativeSpot,
                "join-channel",
                actorJoins,
                actors,
                () => invoker
            );
            var requestHeader = new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "join-channel",
                typeof(ZLinkMessage).Name,
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            )
            {
                FlowId = flowId,
                FlowOrigin = ZLinkFlowOrigin.Application,
            };
            var parts = ZLinkEnvelopeCodec.EncodeParts(
                requestHeader,
                ZLinkMessage.From("join-request"),
                typeof(ZLinkMessage),
                runtime.Registration.Codecs
            );
            var request = new ZLinkBackendActorJoinRequest(
                actorRef,
                actorRef,
                RoutingId.From("source-node"),
                "target-spot",
                1,
                parts[0],
                parts
            );

            Assert.Null(ZLinkFlowContext.Current);
            try
            {
                await dispatcher.DispatchAsync(request, CancellationToken.None);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }

            Assert.Null(ZLinkFlowContext.Current);
            Assert.Equal(flowId, spot.ObservedFlowId);
            Assert.Equal(ZLinkFlowOrigin.Application, spot.ObservedFlowOrigin);
            Assert.Equal("join-request", spot.ObservedRequest);
            Assert.Equal(0, nativeSpot.ActorJoinResultCode);
            var replyHeader = Assert.IsType<ZLinkEnvelopeHeader>(nativeSpot.ActorJoinReplyHeader);
            Assert.Equal(ZLinkMessageKind.Command, replyHeader.Kind);
            Assert.Equal(flowId, replyHeader.FlowId);
            Assert.Equal(ZLinkFlowOrigin.Application, replyHeader.FlowOrigin);
            Assert.Null(replyHeader.CorrelationId);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ReplyCanonicalAdmission_SendsSoleRawPart_NoNestedEnvelope()
    {
        // spec 51 (c56714a52c): the actorJoin(28) reply carries the
        // application reply as a sole raw part — the target must never wrap
        // it in an additional ZLinkApplicationPayloadEnvelopeCodec envelope
        // (the removed .NET-only nested-envelope dialect).
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var spot = new ActorJoinFlowProbeSpot();
            var actorJoins = new ZLinkSpotActorJoinRegistry();
            actorJoins.Bind(spot);
            var actors = new ZLinkSpotActorMembership();
            actors.Add(actor);
            await using var handlerInstances = new ZLinkScopedHandlerInstanceOwner(
                runtime.Services
            );
            var invoker = new ZLinkSpotHandlerInvoker(
                handlerInstances,
                spot,
                runtime.Registration.Codecs,
                ZLinkStreamProtocolDefaults.CreateLz4CompressionCodec()
            );
            var nativeSpot = new CapturingSpot();
            var dispatcher = new ZLinkSpotActorJoinDispatcher(
                runtime,
                nativeSpot,
                "join-channel",
                actorJoins,
                actors,
                () => invoker
            );

            using var emptyRequestPart = Message.From(ReadOnlySpan<byte>.Empty);
            var joinRequest = new ZLinkBackendActorJoinRequest(
                actorRef,
                actorRef,
                RoutingId.From("source-node"),
                "target-spot",
                1,
                emptyRequestPart,
                [emptyRequestPart]
            );
            var rawReplyBytes = "{\"accepted\":true}"u8.ToArray();
            var admission = new ZLinkRemoteActorAdmissionReply(
                Accepted: true,
                ReplyContentType: "application/json",
                Reply: rawReplyBytes
            );

            dispatcher.ReplyCanonicalAdmission(joinRequest, admission);

            Assert.Equal(0, nativeSpot.ActorJoinResultCode);
            Assert.Equal(rawReplyBytes, nativeSpot.ActorJoinReplyMessageBytes);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(RequestResult.NotConnected, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.TimedOut, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(RequestResult.Ok, ZLinkFrameworkErrorKind.Rejected)]
    public async Task DeferredJoin_ReportsSenderTerminalAfterAdmissionDeadline(
        RequestResult terminal,
        ZLinkFrameworkErrorKind expected
    )
    {
        var time = new ControllableTimeProvider();
        var admission = new TaskCompletionSource<(ActorJoinCallback Callback, TimeSpan Timeout)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var node = new CanonicalJoinSpotNode
        {
            CanonicalActorJoinHandler = (callback, timeout) =>
                admission.SetResult((callback, timeout)),
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            includeSpotRoute: true,
            joinTimeProvider: time,
            actorRelocationEnabled: true
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var timeout = TimeSpan.FromMilliseconds(200);
            var join = new ZLinkDeferredActorJoin(
                runtime,
                runtime.GetOrCreateActorState(actor.ActorId),
                actor,
                actor.Context.MeshName,
                actorRef.Generation,
                "spot-ready",
                ZLinkMessage.Empty,
                timeout
            );
            join.ReserveBarrier();
            join.Activate();
            var submitted = await admission.Task.WaitAsync(TimeSpan.FromSeconds(2));
            try
            {
                Assert.Equal(timeout, submitted.Timeout);
                // Native terminal draining can resume after the deadline instant.
                // Only the sender can classify its admission/exhaustion history.
                time.Advance(timeout);
                Assert.False(actor.JoinCompletion.Task.IsCompleted);
            }
            finally
            {
                submitted.Callback(
                    new ZLinkBackendActorJoinResult(
                        terminal,
                        1,
                        actorRef with
                        {
                            NodeRid = node.CanonicalRequest.TargetNodeRid,
                        },
                        "spot-ready",
                        0,
                        0,
                        JoinedSpotGeneration: node.CanonicalRequest.TargetSpotGeneration
                    ),
                    Array.Empty<Message>()
                );
            }
            var completion = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(2));
            if (terminal == RequestResult.Ok)
                Assert.IsType<ZLinkActorJoinCompletion.Rejected>(completion);
            else
                Assert.Equal(
                    expected,
                    Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion).Kind
                );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DeferredJoin_LocalAdmissionKeepsCapturedDeadline()
    {
        var probe = new BlockingActorJoinProbe();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(DeadlineActorJoinSpot),
            blockingActorJoinProbe: probe
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<DeadlineActorJoinSpot>();
            var join = new ZLinkDeferredActorJoin(
                runtime,
                runtime.GetOrCreateActorState(actor.ActorId),
                actor,
                actor.Context.MeshName,
                actorRef.Generation,
                target.Spot.SpotId,
                ZLinkMessage.Empty,
                TimeSpan.FromMilliseconds(200)
            );
            join.ReserveBarrier();
            join.Activate();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var completion = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion).Kind
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocalJoin_WithoutCapturedDeadlineKeepsCallerCancellation()
    {
        var probe = new BlockingActorJoinProbe();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(DeadlineActorJoinSpot),
            blockingActorJoinProbe: probe,
            defaultRequestTimeout: TimeSpan.FromMilliseconds(100)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var target = await runtime.CreateAsync<DeadlineActorJoinSpot>();
            var join = runtime
                .JoinActorAsync(
                    target.Spot.SpotId,
                    actor,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
                .AsTask();
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await Task.Delay(150);
            Assert.False(join.IsCompleted);
            probe.Release.TrySetResult();
            Assert.IsType<ZLinkActorJoinResult.Rejected>(
                await join.WaitAsync(TimeSpan.FromSeconds(2))
            );
        }
        finally
        {
            probe.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DeferredJoin_UsesTheCapturedActorGeneration_WhenRegistryPublishesASuccessor()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        var registry = new ZLinkActorSessionRegistry(runtime.Services);
        ZLinkActorRuntimeState? sourceState = null;
        try
        {
            var actorId = ZLinkActorId.FromBoundary(actorRef.ActorId, "actorId");
            sourceState = registry.GetOrCreate(actorId);
            sourceState.BindNativeActorRef(actorRef);
            var context = sourceState.GetOrCreateContext(() =>
                new ZLinkActorContext(
                    runtime,
                    sourceState,
                    "entry",
                    actorRef.Generation,
                    spotId: null,
                    boundSessionService: new ZLinkBoundSessionService(runtime)
                )
            );
            var actor = new ProbeActor(actorRef.ActorId, context);
            Assert.True(sourceState.BindActorInstance(actor));
            var join = context.JoinSpot("successor-race-target", ZLinkMessage.Empty);

            // Reproduce the reset window after the old context validation:
            // the registry can publish a successor before the old state is fenced.
            registry.RemoveIfCurrent(actorId, sourceState);
            var successor = registry.GetOrCreate(actorId);
            successor.BindNativeActorRef(actorRef with { Generation = actorRef.Generation + 1 });
            Assert.NotSame(sourceState, successor);

            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                join.Defer();

                Assert.True(sourceState.Handoff.CapturesSourceIngress);
                Assert.False(successor.Handoff.CapturesSourceIngress);
            }

            Assert.False(sourceState.Handoff.CapturesSourceIngress);
            Assert.False(successor.Handoff.CapturesSourceIngress);
        }
        finally
        {
            try
            {
                await Task.WhenAll(
                    sourceState?.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask()
                        ?? Task.CompletedTask,
                    registry.ResetGenerationAsync().AsTask()
                );
            }
            finally
            {
                await runtime.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task DeferredJoin_FromBoundSessionRequest_IsScheduledAfterReplyBoundary()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var sourceState = runtime.GetOrCreateActorState(actor.ActorId);
            var join = actor.Context.JoinSpot("missing-bound-session-target", ZLinkMessage.Empty);

            await using var boundSession = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId);
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                join.Defer();
                handler.Complete();
            }

            // Handler completion only registers work at this point. The
            // bound-session reply boundary drains before relocation starts.
            Assert.True(sourceState.Handoff.CapturesSourceIngress);

            await boundSession.DrainAsync(CancellationToken.None);

            Assert.True(
                SpinWait.SpinUntil(
                    () => !sourceState.Handoff.CapturesSourceIngress,
                    TimeSpan.FromSeconds(5)
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ExpiredDeferredJoinReleasesActorBarrierBeforeShutdown()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var join = new ZLinkDeferredActorJoin(
                runtime,
                runtime.GetOrCreateActorState(actor.ActorId),
                actor,
                actor.Context.MeshName,
                actorRef.Generation,
                "missing-spot",
                ZLinkMessage.Empty,
                TimeSpan.Zero
            );
            join.ReserveBarrier();
            join.Activate();

            var completion = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion).Kind
            );
        }
        finally
        {
            await runtime
                .StopAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task OneHandlerCompletes65DeferredActorJoinsWhoseRequestsTotalMoreThan8MiB()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            const int joinCount = 65;
            const int requestBytes = 129 * 1024;
            var actors = new List<ProbeActor>(joinCount);

            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                for (var index = 0; index < joinCount; index++)
                {
                    var distinctRef = actorRef with
                    {
                        ActorId = $"bulk-actor-{index}",
                        Generation = actorRef.Generation + (ulong)index + 1,
                    };
                    var actor = RegisterProbeActor(runtime, distinctRef);
                    actors.Add(actor);
                    var request = ZLinkMessage.From(new byte[requestBytes]);
                    actor.Context.JoinSpot($"bulk-target-{index}", request).Defer();
                }
                handler.Complete();
            }

            var completions = actors.Select(actor => actor.JoinCompletion.Task).ToArray();
            await Task.WhenAll(completions).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(joinCount, completions.Length);
            Assert.True(joinCount * requestBytes > 8 * 1024 * 1024);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    // A deferred Join runs as its reserved barrier's turn (execution gate §6–7).
    // A deadline that elapsed before the barrier ran completes the Join inside
    // that turn and releases it, so the runtime stop that follows can drain it.
    [Fact]
    public async Task DeferredJoinWhoseDeadlineElapsedReleasesItsBarrierTurn()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        var stopped = false;
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                actor
                    .Context.JoinSpot("elapsed-target", ZLinkMessage.Empty)
                    .Timeout(TimeSpan.FromMilliseconds(1))
                    .Defer();
                Thread.Sleep(TimeSpan.FromMilliseconds(20));
                handler.Complete();
            }

            var completion = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                Assert.IsType<ZLinkActorJoinCompletion.Failed>(completion).Kind
            );
            await runtime
                .StopAsync(CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            stopped = true;
        }
        finally
        {
            if (!stopped)
                _ = runtime.StopAsync(CancellationToken.None);
        }
    }

    private static ZLinkSpotActivation GetSpotActivation(
        ZLinkFrameworkRuntime runtime,
        string spotId
    ) =>
        Assert.Single(
            runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
            candidate => candidate.SpotId == spotId
        );

    private static async ValueTask CreateTrackedActorOwnershipAsync(
        IZLinkLocationRepository store,
        string ownerId,
        ZLinkActorOwnershipCoordinator ownership,
        string actorType,
        string actorId,
        RoutingId nodeRid,
        CancellationToken cancellationToken,
        string meshName = "play",
        ulong objectGeneration = 1
    )
    {
        var authority = InMemoryLocationStoreTests.Actor(ownerId, actorId) with
        {
            ActorType = actorType,
            MeshName = meshName,
            ActorRef = new ActorRef(actorId, objectGeneration, meshName, nodeRid),
            OwnerNodeRid = nodeRid,
            OwnerNodeGeneration = 1,
        };
        Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(store, authority)
        );
        var activation = await ownership.ExecuteActorClaimThenActivateAsync(
            ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
            actorType,
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            nodeRid,
            deactivate: null,
            activate: static _ => ValueTask.FromResult(new object()),
            cancellationToken: cancellationToken
        );
        Assert.NotNull(activation.Activated);
        Assert.Null(activation.ExistingLocation);
    }

    private static async ValueTask<ZLinkBackendActorRef> CreateTrackedLocalActorOwnershipAsync(
        IZLinkLocationRepository store,
        ZLinkLocationOwnerToken owner,
        ZLinkActorOwnershipCoordinator ownership,
        ZLinkBackendActorRef actor,
        CancellationToken cancellationToken
    )
    {
        const string meshName = "entry";
        const string stableType = "probe";
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                stableType,
                actor.ActorId,
                "entry:test",
                1,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                meshName,
                actor.NodeRid,
                1
            )
        );
        var snapshot = await ReserveAndCommitLocalAuthorityAsync(
            store,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId),
            ZLinkPlacementObjectKind.Actor,
            stableType,
            actor.NodeRid,
            owner,
            payload,
            new ZLinkCapacityVector(1, 0, null)
        );
        var activation = await ownership.ExecuteActorClaimThenActivateAsync(
            ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
            stableType,
            ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor.ActorId)),
            actor.NodeRid,
            deactivate: null,
            activate: static _ => ValueTask.FromResult(new object()),
            cancellationToken: cancellationToken
        );
        Assert.NotNull(activation.Activated);
        Assert.Null(activation.ExistingLocation);
        return actor with { Generation = snapshot.ObjectGeneration };
    }

    private static async ValueTask<ZLinkAuthoritySnapshot> ReserveAndCommitLocalAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        ZLinkPlacementObjectKind objectKind,
        string stableType,
        RoutingId nodeRid,
        ZLinkLocationOwnerToken owner,
        byte[] payload,
        ZLinkCapacityVector capacity
    )
    {
        var reserve = await store.ReserveAsync(
            new ZLinkObjectReservationRequest(
                objectKind,
                key,
                stableType,
                ReadOnlyMemory<byte>.Empty,
                new ZLinkMeshNodeDescriptorKey("entry", nodeRid),
                1,
                owner,
                payload,
                capacity
            )
        );
        if (reserve is not ZLinkObjectReserveResult.Reserved reserved)
        {
            var descriptor = (await store.ListMeshNodesAsync("entry", default)).Items.Single(item =>
                item.Rid == nodeRid
            );
            throw new InvalidOperationException(
                $"Reserve failed with {reserve.GetType().Name}; "
                    + $"owner={owner.OwnerId}/{owner.LeaseGeneration}, "
                    + $"descriptor={descriptor.OwnerId}/{descriptor.LeaseGeneration}, "
                    + $"lifecycle={descriptor.LifecycleGeneration}, "
                    + $"role={descriptor.ObjectRole}, state={descriptor.State}, weight={descriptor.PlacementWeight}, "
                    + $"actor-capacity={descriptor.Capacity.Actors}, "
                    + $"capabilities={string.Join(',', descriptor.ObjectCapabilities.Select(static value => $"{value.ObjectKind}:{value.StableType}"))}."
            );
        }
        return Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(reserved.Reservation, payload)
            )
            .Snapshot;
    }

    [Fact]
    public async Task RelocationReplyCapability_CapturedRequestCompletesExactlyOnceAfterLocalReplay()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var sourceNodeRid = RoutingId.From("request-source");
            var replies = 0;
            using var frame = CreateRelocationRequestFrame(
                actor,
                sourceNodeRid,
                requestId: 701,
                _ =>
                {
                    Interlocked.Increment(ref replies);
                    return SubmitResult.Ok;
                }
            );
            var handoff = new ZLinkActorHandoffState(actor.ActorId, TimeProvider.System);
            handoff.BeginCapture();

            Assert.Equal(
                ZLinkActorHandoffCaptureResult.Captured,
                handoff.TryCapture(
                    frame,
                    runtime,
                    static (rt, fr) =>
                        ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(rt, "entry", fr)
                )
            );
            var captured = Assert.Single(handoff.SnapshotFrames());
            Assert.False(string.IsNullOrWhiteSpace(captured.RouteContext.ReplyCapability));
            Assert.True(
                runtime.ActorMessageFollower.TryResolveReplyRoute(
                    captured.RouteContext.ReplyCapability!,
                    out var replyNodeRid,
                    out var replyDeadlineUnixMs
                )
            );
            Assert.Equal(actor.NodeRid, replyNodeRid);
            Assert.Equal(frame.RouteContext.DeadlineUnixMs, replyDeadlineUnixMs);
            Assert.False(
                runtime.ActorMessageFollower.TryResolveReplyRoute(
                    $"v2.{actor.NodeRid.ToHex()}.{ulong.MaxValue}.invalid",
                    out _,
                    out _
                )
            );

            using (var reply = Message.From("first"))
                await runtime.ReplyActorNoBindAsync(
                    actor,
                    sourceNodeRid,
                    default,
                    701,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    captured.RouteContext.ReplyCapability,
                    [reply]
                );
            using (var duplicate = Message.From("duplicate"))
                await runtime.ReplyActorNoBindAsync(
                    actor,
                    sourceNodeRid,
                    default,
                    701,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    captured.RouteContext.ReplyCapability,
                    [duplicate]
                );

            Assert.Equal(1, Volatile.Read(ref replies));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RelocationReplyCapability_MessageFollowKeepsTheCapturedCapability()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        using var allowNodeSendAttemptPublication = new ManualResetEventSlim();
        var nodeSendAttemptCountPublished = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var nodeSendAttempt = new TaskCompletionSource<IReadOnlyList<byte[]>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            node.ActorPacketAttempts.Clear();
            node.OnActorPacketAttemptCountPublished = () =>
            {
                node.OnActorPacketAttemptCountPublished = null;
                nodeSendAttemptCountPublished.TrySetResult();
                allowNodeSendAttemptPublication.Wait();
            };
            node.OnActorPacket = snapshot => nodeSendAttempt.TrySetResult(snapshot);
            var sourceNodeRid = RoutingId.From("request-source");
            var completions = new List<byte[]>();
            using var frame = CreateRelocationRequestFrame(
                actor,
                sourceNodeRid,
                requestId: 711,
                parts =>
                {
                    completions.Add(Assert.Single(parts).ToArray());
                    return SubmitResult.Ok;
                }
            );
            ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(runtime, "entry", frame);
            var capturedCapability = Assert.IsType<string>(frame.RouteContext.ReplyCapability);
            var target = new ZLinkBackendActorRef(
                RoutingId.From("remote-owner"),
                actor.ActorId,
                actor.Generation
            );
            var lease = new ZLinkActorMessageFollowLease(
                TimeProvider.System,
                TimeSpan.FromSeconds(5)
            );
            var route = new ZLinkActorMessageFollowRoute(
                actor,
                target,
                "entry",
                SourceNodeGeneration: 13,
                TargetNodeGeneration: 23,
                SourceAuthorityOwnerGeneration: 17,
                TargetAuthorityOwnerGeneration: 27,
                SourceOwnerLeaseGeneration: 19,
                TargetOwnerLeaseGeneration: 29,
                Lease: lease
            );

            runtime.ActorMessageFollower.Enqueue(
                route,
                frame.SourceNodeRid,
                frame.SourceSessionRid,
                frame.RequestId,
                frame.Flags,
                frame.RouteContext,
                frame.Header,
                frame.Body,
                frame.SourceNodeGeneration,
                frame.RequestSource,
                frame.DirectReply
            );

            await nodeSendAttemptCountPublished.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(nodeSendAttempt.Task.IsCompleted);
            allowNodeSendAttemptPublication.Set();
            var attempt = await nodeSendAttempt.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var relay = ReadActorPacket(attempt, Pb.ServiceRecord.CommandOneofCase.ActorRequest);
            Assert.Equal(capturedCapability, frame.RouteContext.ReplyCapability);
            var complete = Assert.IsType<Func<byte[]?, Exception?, ValueTask>>(
                node.ActorPacketTerminal
            );
            Assert.Empty(completions);
            var terminal = new ZLinkActorReply(
                ZlinkStreamMessageKind.Response,
                ZlinkStreamCodec.Raw,
                "reply"u8.ToArray(),
                ZlinkStreamHeaderFlags.None,
                ZlinkStreamMetadata.Empty
            ).ToFrame(frame.Header);
            await complete(terminal, null);
            await complete(terminal, null);
            Assert.Equal(terminal, Assert.Single(completions));
            Assert.Equal(frame.RouteContext.OperationId, relay.Record.OperationId);
            Assert.Equal(frame.RelocationReplyRouteId, relay.Record.Correlation);
            Assert.Equal(1, relay.Record.MessageFollowHopCount);
        }
        finally
        {
            allowNodeSendAttemptPublication.Set();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RelocationReplyCapability_FullCaptureUsesLocalTerminalAndReleasesRoute()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var sourceNodeRid = RoutingId.From("request-source");
            var replies = 0;
            using var frame = CreateRelocationRequestFrame(
                actor,
                sourceNodeRid,
                requestId: 702,
                _ =>
                {
                    Interlocked.Increment(ref replies);
                    return SubmitResult.Ok;
                }
            );
            var handoff = new ZLinkActorHandoffState(
                actor.ActorId,
                TimeProvider.System,
                sourceIngressAdmission: new ZLinkBoundedIngressAdmission(
                    recordCapacity: 1,
                    byteCapacity: 1
                )
            );
            handoff.BeginCapture();

            Assert.Equal(
                ZLinkActorHandoffCaptureResult.Full,
                handoff.TryCapture(
                    frame,
                    runtime,
                    static (rt, fr) =>
                        ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(rt, "entry", fr)
                )
            );
            Assert.NotNull(frame.DirectReply);
            using var first = Message.From("first");
            Assert.Equal(SubmitResult.Ok, frame.DirectReply!([first]));
            using var duplicate = Message.From("duplicate");
            Assert.Equal(SubmitResult.Terminated, frame.DirectReply!([duplicate]));
            Assert.Equal(1, Volatile.Read(ref replies));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RelocationReplyCapability_ExpiresAtOriginalRequestDeadline()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var replies = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 703,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddMilliseconds(20).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    Interlocked.Increment(ref replies);
                    return SubmitResult.Ok;
                }
            );

            await Task.Delay(TimeSpan.FromMilliseconds(100));
            using var late = Message.From("late");
            Assert.Equal(SubmitResult.Terminated, preserved.Reply([late]));
            Assert.Equal(0, Volatile.Read(ref replies));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task RelocationReplyCapability_DeadlineBeyondTimerLimitStaysClaimable()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var attempts = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 706,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddDays(60).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    Interlocked.Increment(ref attempts);
                    return SubmitResult.Backpressured;
                }
            );

            // A deadline beyond the timer limit used to fault the expiry task, which expired
            // the route at once. Give that task the chance to run before claiming the route.
            for (var i = 0; i < 1000; i++)
                await Task.Yield();

            Assert.True(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 706,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [1],
                    CancellationToken.None
                )
            );
            Assert.Equal(1, Volatile.Read(ref attempts));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowDirectReply_BackpressureIsOneShotTerminal()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var attempts = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 704,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(1).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    Interlocked.Increment(ref attempts);
                    return SubmitResult.Backpressured;
                }
            );

            Assert.True(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 704,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [1, 2, 3],
                    CancellationToken.None
                )
            );
            Assert.False(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 704,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [4],
                    CancellationToken.None
                )
            );
            Assert.Equal(1, Volatile.Read(ref attempts));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowDirectReply_ExpiredBeforeAttemptDoesNotInvokeCompletion()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var attempts = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 705,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddMilliseconds(-1).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    Interlocked.Increment(ref attempts);
                    return SubmitResult.Backpressured;
                }
            );

            Assert.True(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 705,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [1],
                    CancellationToken.None
                )
            );
            Assert.Equal(0, Volatile.Read(ref attempts));
            Assert.False(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 705,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [2],
                    CancellationToken.None
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowDirectReply_ZeroDeadlineBackpressureIsOneShotTerminal()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            defaultRequestTimeout: TimeSpan.FromMilliseconds(40)
        );
        try
        {
            var attempts = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 707,
                deadlineUnixMs: 0,
                _ =>
                {
                    Interlocked.Increment(ref attempts);
                    return SubmitResult.Backpressured;
                }
            );

            Assert.True(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 707,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [1],
                    CancellationToken.None
                )
            );
            Assert.Equal(1, Volatile.Read(ref attempts));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowDirectReply_PreCancelledAttemptReleasesClaim()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var admitted = false;
            var successful = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 708,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(1).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    if (!Volatile.Read(ref admitted))
                        return SubmitResult.Backpressured;
                    Interlocked.Increment(ref successful);
                    return SubmitResult.Ok;
                }
            );
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                runtime
                    .ActorMessageFollower.TryCompleteDirectReplyAsync(
                        actor.ActorId,
                        requestId: 708,
                        ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                        preserved.Capability,
                        actor.NodeRid,
                        actor.NodeRid,
                        [1],
                        cancelled.Token
                    )
                    .AsTask()
            );

            Volatile.Write(ref admitted, true);
            Assert.True(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 708,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [2],
                    CancellationToken.None
                )
            );
            Assert.Equal(1, Volatile.Read(ref successful));
            Assert.False(
                await runtime.ActorMessageFollower.TryCompleteDirectReplyAsync(
                    actor.ActorId,
                    requestId: 708,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    preserved.Capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    [3],
                    CancellationToken.None
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocationRuntime_Section9_3_Replay()
    {
        var node = new CapturingSpotNode();
        node.NodeSendAsyncFailures.Enqueue(
            new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
        );
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var handlerCalls = 0;
            var acknowledgements = 0;
            actor.OnRequest = () => Interlocked.Increment(ref handlerCalls);
            var remoteReplyNode = RoutingId.From("replay-source");
            const ulong requestId = 708;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                remoteReplyNode,
                actor.ActorId,
                requestId,
                checked((ulong)DateTimeOffset.UtcNow.AddSeconds(2).ToUnixTimeMilliseconds()),
                static _ => SubmitResult.Ok
            );
            using var frame = CreateRelocationRequestFrame(
                actorRef,
                remoteReplyNode,
                requestId,
                directReply: null,
                replyCapability: preserved.Capability,
                handoffArrivalIndex: 0,
                packetName: "request"
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );

            await pipeline.DispatchReplayAsync(
                new ZLinkSpotActorFrameBatch([frame]),
                _ => Interlocked.Increment(ref acknowledgements),
                CancellationToken.None
            );

            Assert.Equal(1, Volatile.Read(ref handlerCalls));
            Assert.Equal(1, Volatile.Read(ref acknowledgements));
            Assert.Equal(2, node.NodeSendAsyncCalls);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task LocationRuntime_Section9_3_Completion()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var handlerCalls = 0;
            var acknowledgements = 0;
            var directReplies = 0;
            actor.OnRequest = () => Interlocked.Increment(ref handlerCalls);
            var remoteReplyNode = RoutingId.From("replay-source");
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            using var first = CreateRelocationRequestFrame(
                actorRef,
                remoteReplyNode,
                requestId: 709,
                directReply: null,
                handoffArrivalIndex: 0,
                packetName: "request"
            );

            var failure = await Record.ExceptionAsync(() =>
                pipeline
                    .DispatchReplayAsync(
                        new ZLinkSpotActorFrameBatch([first]),
                        _ => Interlocked.Increment(ref acknowledgements),
                        CancellationToken.None
                    )
                    .AsTask()
            );
            var protocolFailure = Assert.IsType<ZLinkFrameworkException>(failure);
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, protocolFailure.Kind);
            Assert.Equal(1, Volatile.Read(ref acknowledgements));

            using var next = CreateRelocationRequestFrame(
                actorRef,
                actorRef.NodeRid,
                requestId: 710,
                _ =>
                {
                    Interlocked.Increment(ref directReplies);
                    return SubmitResult.Ok;
                },
                handoffArrivalIndex: 1,
                packetName: "request"
            );
            await pipeline.DispatchReplayAsync(
                new ZLinkSpotActorFrameBatch([next]),
                _ => Interlocked.Increment(ref acknowledgements),
                CancellationToken.None
            );

            Assert.Equal(2, Volatile.Read(ref handlerCalls));
            Assert.Equal(2, Volatile.Read(ref acknowledgements));
            Assert.Equal(1, Volatile.Read(ref directReplies));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowRemoteReplyRelay_UsesCanonicalNodeAsyncAdmission()
    {
        var node = new CapturingSpotNode();
        node.NodeSendResults.Enqueue(SubmitResult.Backpressured);
        node.NodeSendResults.Enqueue(SubmitResult.Ok);
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var remoteReplyNode = RoutingId.From("remote-reply-node");
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                remoteReplyNode,
                actor.ActorId,
                requestId: 706,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(1).ToUnixTimeMilliseconds()
                ),
                static _ => SubmitResult.Ok
            );
            using var reply = Message.From("reply");

            await runtime.ReplyActorNoBindAsync(
                actor,
                sourceNodeRid: remoteReplyNode,
                sourceSessionRid: default,
                requestId: 706,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                preserved.Capability,
                [reply]
            );

            Assert.Equal(1, node.NodeSendAsyncCalls);
            Assert.Equal(2, node.NodeSendAttempts.Count);
            Assert.All(node.NodeSendAttempts, static attempt => Assert.NotEmpty(attempt));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowLocalReply_BackpressureIsOneShotTerminal()
    {
        var node = new CapturingSpotNode();
        var fallbackReplies = 0;
        node.BeforeNoBindReply = _ => Interlocked.Increment(ref fallbackReplies);
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var attempts = 0;
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                actor.NodeRid,
                actor.ActorId,
                requestId: 709,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(1).ToUnixTimeMilliseconds()
                ),
                _ =>
                {
                    Interlocked.Increment(ref attempts);
                    return SubmitResult.Backpressured;
                }
            );
            using var reply = Message.From("local-reply");

            await runtime.ReplyActorNoBindAsync(
                actor,
                sourceNodeRid: actor.NodeRid,
                sourceSessionRid: default,
                requestId: 709,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                preserved.Capability,
                [reply]
            );

            Assert.Equal(1, Volatile.Read(ref attempts));
            using var duplicate = Message.From("duplicate");
            await runtime.ReplyActorNoBindAsync(
                actor,
                sourceNodeRid: actor.NodeRid,
                sourceSessionRid: default,
                requestId: 709,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                preserved.Capability,
                [duplicate]
            );
            Assert.Equal(1, Volatile.Read(ref attempts));
            Assert.Equal(0, Volatile.Read(ref fallbackReplies));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MessageFollowRemoteReplyRelay_DoesNotSubmitAfterDeadline()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var remoteReplyNode = RoutingId.From("expired-reply-node");
            var preserved = runtime.ActorMessageFollower.PreserveDirectReply(
                remoteReplyNode,
                actor.ActorId,
                requestId: 710,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddMilliseconds(100).ToUnixTimeMilliseconds()
                ),
                static _ => SubmitResult.Ok
            );
            await Task.Delay(TimeSpan.FromMilliseconds(300));
            using var reply = Message.From("late-reply");

            await runtime.ReplyActorNoBindAsync(
                actor,
                sourceNodeRid: remoteReplyNode,
                sourceSessionRid: default,
                requestId: 710,
                flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                preserved.Capability,
                [reply]
            );

            Assert.Empty(node.NodeSendAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static ZLinkSpotActorFrame CreateRelocationRequestFrame(
        ZLinkBackendActorRef actor,
        RoutingId sourceNodeRid,
        ulong requestId,
        Func<IReadOnlyList<Message>, SubmitResult>? directReply,
        string? replyCapability = null,
        long? handoffArrivalIndex = null,
        string? packetName = null
    )
    {
        return new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            actor,
            actor,
            sourceNodeRid,
            default,
            requestId,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(11, requestId),
                MessageFollowHopCount: 0,
                TargetNodeGeneration: 13,
                AuthorityOwnerGeneration: 17,
                OwnerLeaseGeneration: 19,
                ReplyRequestId: requestId,
                ReplyFlags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                ReplyCapability: replyCapability,
                DeadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                )
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(requestId),
                packetName ?? $"relocation-reply-{requestId}",
                ZlinkStreamMetadata.Empty
            ),
            Message.From("request"),
            sourceNodeGeneration: 23,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "request-owner",
                29,
                sourceNodeRid,
                NodeGeneration: 23
            ),
            directReply,
            handoffArrivalIndex: handoffArrivalIndex
        );
    }

    private static async Task DispatchAsync(
        ZLinkEntrySpotActivation activation,
        ZLinkSpotActorPacketDescriptor descriptor,
        ZLinkActorRuntimeState state,
        ProbeActor actor,
        string name
    )
    {
        var header = CreateHeader(name);
        using var body = Message.From(Encoding.UTF8.GetBytes(name));
        await state
            .ExecuteDispatchAsync(
                ct => activation.InvokeActorPacketAsync(descriptor, actor, header, body, ct),
                CancellationToken.None
            )
            .ConfigureAwait(false);
    }

    private static (
        ZLinkServiceWireCodec.StatefulRecord Record,
        Pb.ServiceRecord Packet,
        byte[] Header,
        byte[] Body
    ) ReadActorPacket(IReadOnlyList<byte[]> parts, Pb.ServiceRecord.CommandOneofCase command)
    {
        Assert.Equal(2, parts.Count);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                parts[0],
                out var wire,
                out var error,
                parts[1].Length
            ),
            error.ToString()
        );
        Assert.Equal(command, wire.CommandCase);
        Assert.True(
            ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(
                (wire.ActorSend?.PayloadDescriptor ?? wire.ActorRequest?.PayloadDescriptor)!
            )
        );
        using var payload = Message.From(parts[1]);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(payload, out var view)
        );
        Assert.Equal(2, view.Count);
        return (
            ZLinkServiceWireCodec.ProjectStateful(wire, "entry"),
            wire,
            view.GetSpan(0).ToArray(),
            view.GetSpan(1).ToArray()
        );
    }

    private static async ValueTask DispatchActorPacketAsync(
        ZLinkFrameworkRuntime runtime,
        string actorId,
        ulong actorGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        RoutingId authenticatedRelayNodeRid,
        RoutingId relayNodeRid,
        ulong relayNodeGeneration,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        RoutingId sourceSessionRid,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        byte[] applicationMetadata,
        MeshOperationId operationId,
        byte messageFollowHopCount,
        ulong replyRequestId,
        uint replyFlags,
        string? replyCapability,
        ulong deadlineUnixMs,
        byte[] header,
        byte[] body,
        CancellationToken cancellationToken,
        Action<byte[]>? onReply = null,
        byte[]? goldenHead = null
    )
    {
        var node = runtime.GetSpotNodeRuntime("entry", targetNodeRid).Node;
        var target = new ActorRef(actorId, actorGeneration, "entry", targetNodeRid);
        var actor = target.ToBackend();
        var bound = ZLinkActorBoundSessionHandoffMetadata.TryDecode(
            applicationMetadata,
            out var binding
        );
        var request = replyRequestId != 0;
        using var headerPart = Message.From(header);
        using var bodyPart = Message.From(body);
        var payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([
            headerPart,
            bodyPart,
        ]);
        var tail = bound
            ? new Pb.BoundSessionTail
            {
                SourceSessionRid = ByteString.CopyFrom(sourceSessionRid.ToBytes()),
                SourceBindingGeneration = binding.BindingGeneration,
                SourceSessionSequence = binding.SessionSequence,
            }
            : null;
        var head =
            goldenHead
            ?? ZLinkServiceWireCodec.EncodeActorRecord(
                request,
                replyRequestId,
                operationId,
                target,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                payload.Length,
                messageFollowHopCount,
                tail
            );
        var command = request
            ? Pb.ServiceRecord.CommandOneofCase.ActorRequest
            : Pb.ServiceRecord.CommandOneofCase.ActorSend;
        var wire = ReadActorPacket([head, payload], command);
        var record = wire.Record;
        Assert.Equal(relayNodeRid, authenticatedRelayNodeRid);
        Assert.True(
            ZLinkFrameworkRuntime.MatchesAdmittedNodeLifecycle(
                node.MeshStatus(),
                node.MeshPeers(),
                authenticatedRelayNodeRid,
                relayNodeGeneration
            )
        );

        Func<IReadOnlyList<Message>, SubmitResult>? reply = request
            ? parts =>
            {
                onReply?.Invoke(Assert.Single(parts).ToArray());
                return SubmitResult.Ok;
            }
            : null;

        await DispatchDecodedActorPacketAsync(
            runtime,
            wire,
            sourceNodeRid,
            sourceNodeGeneration,
            requestSource,
            deadlineUnixMs,
            reply,
            cancellationToken
        );
    }

    private static async ValueTask DispatchDecodedActorPacketAsync(
        ZLinkFrameworkRuntime runtime,
        (
            ZLinkServiceWireCodec.StatefulRecord Record,
            Pb.ServiceRecord Packet,
            byte[] Header,
            byte[] Body
        ) wire,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ulong deadlineUnixMs,
        Func<IReadOnlyList<Message>, SubmitResult>? reply,
        CancellationToken cancellationToken
    )
    {
        var record = wire.Record;
        var request = record.Correlation != 0;
        using var batch = new MeshReceiveBatch();
        var incoming = new MeshReceiveRecord(
            request ? MeshRecordKind.ActorRequest : MeshRecordKind.ActorSend,
            MeshReadyDomains.Application,
            sourceNodeRid,
            string.Empty,
            sourceNodeGeneration,
            default,
            record.OperationId,
            MeshOperationKind.ActorRequest,
            null,
            null,
            null,
            0,
            2,
            0,
            0,
            null,
            reply,
            targetNodeGeneration: record.TargetNodeGeneration,
            authorityOwnerGeneration: record.AuthorityOwnerGeneration,
            ownerLeaseGeneration: record.OwnerLeaseGeneration,
            messageFollowHopCount: record.MessageFollowHopCount,
            replyRouteId: record.Correlation,
            deadlineUnixMs: deadlineUnixMs,
            actorPacket: ZLinkServiceWireCodec.ActorCommand(wire.Packet)
        );
        batch.Add(incoming, [Message.From(wire.Header), Message.From(wire.Body)]);
        var parts = ZLinkMeshRecordAdapters.ToActorParts(
            batch,
            0,
            incoming,
            record.TargetActor,
            record.Correlation,
            requestSource,
            reply
        );
        await DispatchEntryActorPartsAsync(runtime, parts, cancellationToken);
    }

    private static ValueTask DispatchEntryActorPartsAsync(
        ZLinkFrameworkRuntime runtime,
        IReadOnlyList<ZLinkBackendActorPart> parts,
        CancellationToken cancellationToken
    )
    {
        var pipeline = new ZLinkActorInboundPipeline(
            runtime,
            new ZLinkEntrySpotActorInboundEndpoint(runtime),
            "entry"
        );
        var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            runtime,
            "entry",
            parts
        );
        return pipeline.DispatchAsync(frames, cancellationToken);
    }

    private static ZlinkStreamHeader CreateHeader(string name)
    {
        return new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            name,
            ZlinkStreamMetadata.Empty
        );
    }

    private static IReadOnlyList<ZLinkBackendActorPart> CreateStaleManagedParts(
        ZLinkBackendActorRef actor,
        ZLinkServiceWireCodec.RequestSourceFence source,
        MeshOperationId operation,
        IReadOnlyList<Message> messages,
        uint flags,
        Func<IReadOnlyList<Message>, SubmitResult>? directReply = null,
        byte messageFollowHopCount = 0
    )
    {
        var route = new ZLinkBackendActorRouteContext(
            operation,
            MessageFollowHopCount: messageFollowHopCount,
            TargetNodeGeneration: 43,
            AuthorityOwnerGeneration: 47,
            OwnerLeaseGeneration: 53,
            ReplyRequestId: flags == 0 ? 0 : operation.Low,
            ReplyFlags: flags,
            DeadlineUnixMs: 59
        );
        return messages
            .Select(
                (message, index) =>
                    new ZLinkBackendActorPart(
                        actor,
                        source.NodeRid,
                        default,
                        flags == 0 ? 0 : operation.Low,
                        flags,
                        message,
                        More: index + 1 < messages.Count,
                        RouteContext: route,
                        SourceNodeGeneration: source.NodeGeneration,
                        RequestSource: source,
                        DirectReply: index == 0 ? directReply : null
                    )
            )
            .ToArray();
    }

    private static ZLinkEntrySpotActivation CreateActivation(IServiceProvider services)
    {
        return CreateActivationWithRuntime(services, new CapturingSpot()).Activation;
    }

    private static ILoggerFactory CreateFlowTestLoggerFactory() =>
        LoggerFactory.Create(builder => builder.AddProvider(NullLoggerProvider.Instance));

    private async Task<(
        ZLinkFrameworkRuntime Runtime,
        ZLinkBackendActorRef ActorRef
    )> CreateStartedRuntimeAsync(
        CapturingSpotNode node,
        CapturingMessageFlowObserver? messageFlowObserver = null,
        ZLinkDiagnosticsLevel? messageFlowMode = null,
        IZLinkAutoConnectTopologyQuery? topology = null,
        bool includeJoinTarget = false,
        Type? entrySpotType = null,
        Type? userSpotType = null,
        BlockingSpotCreateProbe? blockingCreateProbe = null,
        BlockingActorJoinProbe? blockingActorJoinProbe = null,
        bool includeActorFactory = true,
        bool includeSpotRoute = false,
        bool preseedActorOwnership = true,
        TimeSpan? defaultRequestTimeout = null,
        ZLinkUserSpotExecutionMode userSpotExecutionMode = ZLinkUserSpotExecutionMode.SpotWide,
        bool includeInstanceSpotRoute = false,
        Type? instanceSpotType = null,
        ColdSendProbe? instanceDispatchProbe = null,
        Func<IZLinkLocationStore, IZLinkLocationStore>? locationStoreWrapper = null,
        IZLinkSpotRetireTarget? retireTarget = null,
        DispatchProbe? dispatchProbe = null,
        bool includeEntryChannelMembership = false,
        bool includeImmediateIngressHandlers = false,
        bool includeEntrySpotActivation = true,
        ManualTimeProvider? locationTimeProvider = null,
        Action<ZLinkLocationRuntime>? locationRuntimeCapture = null,
        Func<IZLinkMeshNodeLocationResolver, IZLinkMeshNodeLocationResolver>? meshResolverWrapper =
            null,
        Action<IZLinkLocationRepository>? locationStoreCapture = null,
        AcceptedSendProbe? acceptedSendProbe = null,
        ILoggerFactory? loggerFactory = null,
        TimeProvider? joinTimeProvider = null,
        TimeSpan? sessionReplacementCallbackTimeout = null,
        bool objectClient = false,
        Action<ZLinkSpotNodeRegistration>? configureNode = null,
        EntryTimerSerialProbe? entryTimerProbe = null,
        bool actorRelocationEnabled = false,
        Action<IZLinkActorContext>? onActorFactory = null,
        bool inMemoryLocationStore = false
    )
    {
        const string locationOwnerId = "entry-spot-dispatch-owner";
        var locationTime = locationTimeProvider ?? new ManualTimeProvider();
        var locationProvider = ZLinkInMemoryLocationStore.CreateEmptyForTesting(
            new StoreWallClockTimeProvider(locationTime)
        );
        var runtimeLocationProvider =
            locationStoreWrapper?.Invoke(locationProvider) ?? locationProvider;
        var locationOptions = new ZLinkLocationOptions
        {
            PollingInterval = TimeSpan.Zero,
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(1),
        };
        IZLinkLocationRepository locationStore = inMemoryLocationStore
            ? new ZLinkInMemoryLocationRepository(locationTime)
            : new ZLinkProviderLocationRepository(
                locationProvider,
                locationTime,
                locationOptions.OwnerLeaseFencingMargin * 3
            );
        locationStoreCapture?.Invoke(locationStore);
        // One host shares one repository, which holds the owner lease of the host.
        IZLinkLocationRepository runtimeLocationStore = inMemoryLocationStore
            ? locationStore
            : new ZLinkProviderLocationRepository(runtimeLocationProvider, locationTime);
        await locationStore.ClaimLiveOwnerAsync(locationOwnerId, TimeSpan.FromMinutes(5));
        var leaseTracker = new ZLinkOwnerLeaseTracker(
            runtimeLocationStore,
            locationOptions,
            locationTime
        );
        var locationResolvers = new ZLinkStoreLocationResolvers(
            runtimeLocationStore,
            leaseTracker,
            options: locationOptions
        );
        var locationRuntime = new ZLinkLocationRuntime(
            locationOptions,
            runtimeLocationStore,
            locationTime
        );
        _locationResources.Push(locationRuntime);
        locationRuntimeCapture?.Invoke(locationRuntime);
        Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
        var locationLifecycle = new ZLinkLocationLifecycle(locationRuntime, locationResolvers);
        _locationResources.Push(locationLifecycle);
        var actorRef =
            node.ActorLookupResult
            ?? new ZLinkBackendActorRef(
                RoutingId.From(includeActorFactory ? "entry-node" : "actor-node"),
                "actor-a",
                1
            );
        var serviceCollection = new ServiceCollection()
            .AddSingleton(locationTime)
            .AddSingleton<FlowJoinProbe>()
            .AddSingleton<LocalEntryJoinProbe>()
            .AddSingleton<IZLinkAutoConnectTopologyQuery>(
                topology ?? KnownRouteMeshTopology.Instance
            )
            .AddSingleton(locationRuntime)
            .AddSingleton(locationLifecycle)
            .AddSingleton(leaseTracker)
            .AddSingleton(locationResolvers)
            .AddSingleton<IZLinkMeshNodeLocationResolver>(
                meshResolverWrapper?.Invoke(locationResolvers) ?? locationResolvers
            )
            .AddSingleton(
                new ZLinkLocationAddressResolvers(locationResolvers, new ZLinkSpotHandleRegistry())
            )
            .AddSingleton(blockingCreateProbe ?? new BlockingSpotCreateProbe())
            .AddSingleton(blockingActorJoinProbe ?? new BlockingActorJoinProbe())
            .AddSingleton<MeshRouteContextCapture>()
            .AddTransient<ProbeActorFactory>()
            .AddTransient<ProbeActorRequestHandler>()
            .AddTransient<ProbeActorFlowJoinRequestHandler>()
            .AddTransient<ProbeActorDestroyRequestHandler>()
            .AddTransient<ProbeActorThrowingRequestHandler>()
            .AddTransient<MeshChannelRequestHandler>()
            .AddTransient<MeshRouteRequestHandler>();
        if (onActorFactory is not null)
            serviceCollection.AddSingleton(onActorFactory);
        if (acceptedSendProbe is not null)
            serviceCollection.AddSingleton(acceptedSendProbe);
        if (entryTimerProbe is not null)
            serviceCollection
                .AddSingleton(entryTimerProbe)
                .AddTransient<BlockingProbeRouteHandler>()
                .AddTransient<EntryTimerProbeHandler>();
        if (instanceDispatchProbe is not null)
            serviceCollection
                .AddSingleton(instanceDispatchProbe)
                .AddTransient<ColdSendInstanceHandler>()
                .AddTransient<AdmissionInstanceHandler>();
        if (dispatchProbe is not null)
        {
            serviceCollection.AddSingleton(dispatchProbe);
            serviceCollection.AddTransient<ProbeActorSendHandler>();
            serviceCollection.AddTransient<BlockedEntryRequestHandler>();
        }
        if (retireTarget is not null)
            serviceCollection.AddSingleton<IZLinkSpotRetireTarget>(retireTarget);
        ZLinkFrameworkRuntime? runtime = null;
        serviceCollection.AddSingleton<ZLinkFrameworkRuntime>(_ => runtime!);
        serviceCollection.AddSingleton<IZLinkRouteClient>(_ => new ZLinkRouteClient(runtime!));
        if (loggerFactory is not null)
            serviceCollection.AddSingleton(loggerFactory);
        var services = serviceCollection.BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration
        {
            TimeProvider = joinTimeProvider ?? TimeProvider.System,
            DefaultRequestTimeout = defaultRequestTimeout ?? TimeSpan.FromSeconds(1),
            SessionReplacementCallbackTimeout =
                sessionReplacementCallbackTimeout ?? TimeSpan.FromSeconds(30),
            ImplicitHandlerAutoRegistrationEnabled = false,
        };
        registration.Locations.StoreInstance = runtimeLocationProvider;
        registration.Locations._repository = runtimeLocationStore;
        if (messageFlowMode is { } mode)
            registration.DispatchOptions.Diagnostics.SetLevel(mode);
        else if (messageFlowObserver is not null)
            registration.DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Detailed);
        registration.SpotNodes["entry"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "entry",
            RoutingId = RoutingId.From("entry-node"),
            Router = new ZLinkSpotRouterCapabilityRegistration { BindEndpoint = "inproc://entry" },
            EntrySpotType = includeEntrySpotActivation
                ? entrySpotType ?? typeof(ProbeEntrySpot)
                : null,
        };
        registration.SpotNodes["entry"].Router!.AcquisitionMode =
            ZLinkPeerAcquisitionMode.AutoConnect;
        if (includeImmediateIngressHandlers)
        {
            registration
                .SpotNodes["entry"]
                .RouteRequestHandlers.Add(
                    new ZLinkRouteHandlerRegistration(
                        typeof(MeshRouteRequestHandler),
                        typeof(MeshRequest),
                        typeof(MeshReply),
                        "ExactRequest"
                    )
                );
            var startupChannel = new ZLinkMeshChannelMembership { ChannelName = "startup-channel" };
            startupChannel.RequestHandlers.Add(
                new ZLinkChannelHandlerRegistration(
                    typeof(MeshChannelRequestHandler),
                    typeof(MeshRequest),
                    typeof(MeshReply),
                    "ExactRequest"
                )
            );
            registration.SpotNodes["entry"].ChannelMemberships.Add(startupChannel);
        }
        if (includeEntryChannelMembership)
        {
            registration
                .SpotNodes["entry"]
                .ChannelMemberships.Add(new ZLinkMeshChannelMembership { ChannelName = "entry" });
        }
        if (objectClient)
        {
            new ZLinkMeshNodeBuilder(registration.SpotNodes["entry"]).Objects().Client();
        }
        if (includeActorFactory)
        {
            new Zlink.Framework.Runtime.Configuration.Builders.ZLinkMeshNodeBuilder(
                registration.SpotNodes["entry"]
            )
                .Objects()
                .Server()
                .AddActorFactory<ProbeActor, ProbeActorFactory>(
                    "probe",
                    factory =>
                    {
                        if (actorRelocationEnabled)
                            factory.RecreateOnRelocation();
                        else
                            factory.DisableRelocation();
                    }
                );
        }
        if (includeJoinTarget)
        {
            registration.SpotNodes["entry"].SpotFactories.Add(typeof(JoinTargetSpot));
            registration.SpotNodes["entry"].SpotRelocations[typeof(JoinTargetSpot).FullName!] =
                new ZLinkObjectRelocationRegistration(
                    typeof(JoinTargetSpot),
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 0,
                    AdapterType: null,
                    AdapterInvoker: null
                );
        }
        if (userSpotType is not null)
        {
            registration.SpotNodes["entry"].SpotFactories.Add(userSpotType);
            registration.SpotNodes["entry"].UserSpotFactoryOptions[userSpotType] =
                new ZLinkUserSpotFactoryConfiguration(ExecutionMode: userSpotExecutionMode);
            registration.SpotNodes["entry"].SpotRelocations[userSpotType.FullName!] =
                new ZLinkObjectRelocationRegistration(
                    userSpotType,
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 0,
                    AdapterType: null,
                    AdapterInvoker: null
                );
        }
        if (includeActorFactory || includeJoinTarget || userSpotType is not null)
        {
            registration.SpotNodes["entry"].ObjectRole = ZLinkMeshNodeObjectRole.Server;
            registration.SpotNodes["entry"].ObjectRoleSelected = true;
        }
        if (includeInstanceSpotRoute)
        {
            registration.SpotNodes["entry"].InstanceSpotFactories["Tests.InstanceSpot"] =
                new ZLinkInstanceSpotFactoryRegistration(
                    instanceSpotType ?? typeof(ProbeInstanceSpot),
                    new ZLinkInstanceSpotFactoryConfiguration()
                );
            registration.SpotNodes["entry"].InstanceSpotRelocations["Tests.InstanceSpot"] =
                new ZLinkObjectRelocationRegistration(
                    instanceSpotType ?? typeof(ProbeInstanceSpot),
                    new ZLinkObjectPlacementOptions(),
                    PolicyKind: 0,
                    AdapterType: null,
                    AdapterInvoker: null
                );
            registration.SpotNodes["entry"].ObjectRole = ZLinkMeshNodeObjectRole.Server;
            registration.SpotNodes["entry"].ObjectRoleSelected = true;
        }
        configureNode?.Invoke(registration.SpotNodes["entry"]);
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        node.ActorPacketRuntime = runtime;
        node.NodeDisposeHandler = async () =>
        {
            _ = await locationLifecycle
                .RemoveMeshNodeDescriptorAsync(
                    new ZLinkMeshNodeDescriptorKey("entry", RoutingId.From("entry-node"))
                )
                .ConfigureAwait(false);
        };
        await runtime.StartAsync(CancellationToken.None);
        var preparingDescriptor = (
            await locationStore.ListMeshNodesAsync("entry", default)
        ).Items.SingleOrDefault(item => item.Rid == RoutingId.From("entry-node"));
        Assert.NotNull(preparingDescriptor);
        if (preparingDescriptor is not null)
        {
            var servingDescriptor = preparingDescriptor with
            {
                DescriptorRevision = checked(preparingDescriptor.DescriptorRevision + 1),
                State = ZLinkFrameworkRuntimeState.Serving,
            };
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await locationRuntime.WriteDescriptorAsync(
                        servingDescriptor,
                        ZLinkLocationWriteIntent.Renew
                    )
                ).Status
            );
        }
        registration.SpotNodes["entry"].SpotRelocations.Clear();
        var localSpotType = userSpotType ?? (includeJoinTarget ? typeof(JoinTargetSpot) : null);
        if (localSpotType is not null)
        {
            node.BeforeGetOrCreateSpot = spotId =>
                PublishLocalSpotAuthorityAsync(
                        locationStore,
                        locationRuntime.OwnerToken,
                        localSpotType.FullName!,
                        spotId
                    )
                    .AsTask()
                    .GetAwaiter()
                    .GetResult();
        }
        if (includeActorFactory && preseedActorOwnership)
        {
            actorRef = await CreateTrackedLocalActorOwnershipAsync(
                locationStore,
                locationRuntime.OwnerToken,
                locationLifecycle.ActorOwnership,
                actorRef,
                CancellationToken.None
            );
        }
        else
        {
            var seedOwner =
                actorRef.NodeRid == RoutingId.From("entry-node")
                    ? locationRuntime.OwnerToken.OwnerId
                    : locationOwnerId;
            Assert.NotNull(
                await AuthorityLocationTestFixture.PublishActorAsync(
                    locationStore,
                    InMemoryLocationStoreTests.Actor(seedOwner, actorRef.ActorId) with
                    {
                        MeshName = "entry",
                        ActorRef = new ActorRef(
                            actorRef.ActorId,
                            actorRef.Generation,
                            "entry",
                            actorRef.NodeRid
                        ),
                        OwnerNodeRid = actorRef.NodeRid,
                        OwnerNodeGeneration = 1,
                    }
                )
            );
        }
        if (includeSpotRoute)
        {
            Assert.NotNull(
                await AuthorityLocationTestFixture.PublishSpotAsync(
                    locationStore,
                    InMemoryLocationStoreTests.Spot(locationOwnerId, "spot-ready") with
                    {
                        MeshName = "entry",
                        OwnerNodeRid = RoutingId.From("spot-node"),
                        OwnerNodeGeneration = 1,
                    }
                )
            );
        }
        if (
            includeInstanceSpotRoute
            && registration
                .SpotNodes["entry"]
                .InstanceSpotRelocations.ContainsKey("Tests.InstanceSpot")
        )
        {
            _ = await PublishLocalInstanceSpotAuthorityAsync(
                locationStore,
                locationRuntime.OwnerToken,
                "Tests.InstanceSpot",
                "spot-ready"
            );
        }
        return (runtime, actorRef);
    }

    private static ZLinkBackendRouteReceived CreateImmediateMeshRequest(
        string value,
        string? channelName,
        ulong requestSequence,
        TaskCompletionSource<string> reply
    )
    {
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            channelName ?? "entry",
            "ExactRequest",
            ZLinkEnvelopeCodec.DefaultContentType,
            $"startup-{requestSequence}",
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(
            header,
            new MeshRequest(value),
            typeof(MeshRequest),
            null
        );
        return new ZLinkBackendRouteReceived(
            parts,
            RoutingId.From("startup-source"),
            spotId: null,
            requestSequence,
            reply: replyParts =>
            {
                var decoded = ZLinkEnvelopeCodec.DecodeBody(replyParts, typeof(MeshReply));
                reply.TrySetResult(Assert.IsType<MeshReply>(decoded).Value);
                return SubmitResult.Ok;
            },
            channelName
        );
    }

    private static async ValueTask<ulong> PublishLocalSpotAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkLocationOwnerToken owner,
        string stableType,
        string spotId
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        if (await store.ReadAuthorityAsync(key) is ZLinkAuthorityReadResult.Found found)
            return found.Snapshot.ObjectGeneration;

        var payload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                stableType,
                spotId,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "entry",
                RoutingId.From("entry-node"),
                1
            )
        );
        await ReserveAndCommitLocalAuthorityAsync(
            store,
            key,
            ZLinkPlacementObjectKind.UserSpot,
            stableType,
            RoutingId.From("entry-node"),
            owner,
            payload,
            new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
            )
        );
        var committed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        return committed.Snapshot.ObjectGeneration;
    }

    private static async ValueTask<ulong> PublishLocalInstanceSpotAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkLocationOwnerToken owner,
        string stableType,
        string spotId
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        if (await store.ReadAuthorityAsync(key) is ZLinkAuthorityReadResult.Found found)
            return found.Snapshot.ObjectGeneration;

        var payload = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
            new ZLinkInstanceSpotAuthorityPayload(
                ZLinkInstanceSpotAuthorityState.Ready,
                spotId,
                stableType,
                "entry",
                RoutingId.From("entry-node"),
                1,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration)
            )
        );
        await ReserveAndCommitLocalAuthorityAsync(
            store,
            key,
            ZLinkPlacementObjectKind.InstanceSpot,
            stableType,
            RoutingId.From("entry-node"),
            owner,
            payload,
            new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.InstanceSpot, stableType, 1)
            )
        );
        var committed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        return committed.Snapshot.ObjectGeneration;
    }

    private sealed class KnownRouteMeshTopology : IZLinkAutoConnectTopologyQuery
    {
        public static KnownRouteMeshTopology Instance { get; } = new();

        public ZLinkRouteMeshTargetClassification ClassifyRouteMeshTarget(
            string meshName,
            RoutingId nodeRid
        )
        {
            _ = meshName;
            _ = nodeRid;
            return ZLinkRouteMeshTargetClassification.ReadyEligible;
        }
    }

    private sealed class TestRouteMeshTopology(
        ZLinkRouteMeshTargetClassification classification,
        IReadOnlyList<ZLinkRouteMeshPeerIdentity>? CompleteSnapshot
    ) : IZLinkAutoConnectTopologyQuery
    {
        public ZLinkRouteMeshTargetClassification ClassifyRouteMeshTarget(
            string meshName,
            RoutingId nodeRid
        )
        {
            _ = meshName;
            _ = nodeRid;
            return classification;
        }

        public IReadOnlyList<ZLinkRouteMeshPeerIdentity>? GetCompleteRouteMeshPeers(string meshName)
        {
            _ = meshName;
            return CompleteSnapshot;
        }
    }

    private static void ConfigureNotConnectedEntryJoin(CapturingSpotNode node)
    {
        node.EntrySpotJoinResult = new ZLinkBackendActorJoinEntrySpotResult(
            RequestResult.NotConnected,
            0,
            new ZLinkBackendActorRef(RoutingId.From("actor-node"), "actor-a", 1),
            RoutingId.From("entry-node"),
            "entry-spot",
            0,
            0
        );
    }

    private static (
        ZLinkEntrySpotActivation Activation,
        ZLinkFrameworkRuntime Runtime
    ) CreateActivationWithRuntime(
        IServiceProvider services,
        IZLinkBackendSpot spot,
        Type? entrySpotType = null
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );

        var scope = services.CreateAsyncScope();
        var activation = new ZLinkEntrySpotActivation(
            runtime,
            services,
            scope,
            spot,
            "entry-id",
            entrySpotType ?? typeof(ProbeEntrySpot),
            RoutingId.From("entry-node"),
            "entry",
            "entry-channel",
            TimeSpan.FromSeconds(5),
            new ZLinkSpotOutboundTransport(spot, CancellationToken.None)
        );
        activation.InitializeRuntimeResources();
        return (activation, runtime);
    }

    private static ProbeActor RegisterProbeActor(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actorRef
    )
    {
        var state = runtime.GetOrCreateActorState(actorRef.ActorId);
        state.BindNativeActorRef(actorRef);
        var operation = state
            .GetOrStartActorCreationAsync(
                "probe",
                failIfExists: false,
                () =>
                {
                    var context = state.GetOrCreateContext(() =>
                        new ZLinkActorContext(
                            runtime,
                            state,
                            "entry",
                            actorRef.Generation,
                            spotId: null,
                            new ZLinkBoundSessionService(runtime)
                        )
                    );
                    return Task.FromResult<IZLinkActor>(new ProbeActor(actorRef.ActorId, context));
                },
                CancellationToken.None
            )
            .AsTask()
            .GetAwaiter()
            .GetResult();
        var actor = Assert.IsType<ProbeActor>(operation.Task.GetAwaiter().GetResult());
        state.BindActorInstance(actor);
        return actor;
    }

    private static IReadOnlyList<ZLinkBackendActorPart> CreateActorRequestParts(
        ZLinkBackendActorRef actorRef,
        string packetName,
        string value,
        ulong requestId,
        uint flags,
        bool malformedPayload = false,
        string sourceNodeRid = "entry-node",
        string? sourceSessionRid = "source-session",
        ZlinkStreamMessageKind kind = ZlinkStreamMessageKind.Request
    )
    {
        var sourceNode = RoutingId.From(sourceNodeRid);
        var sourceSession = sourceSessionRid is null ? default : RoutingId.From(sourceSessionRid);
        var header = new ZlinkStreamHeader(
            kind,
            ZlinkStreamCodec.Json,
            kind == ZlinkStreamMessageKind.Request
                ? ZlinkStreamHeaderFlags.HasRequestSeq
                : ZlinkStreamHeaderFlags.None,
            kind == ZlinkStreamMessageKind.Request ? new ZlinkStreamRequestSeq(7) : null,
            packetName,
            ZlinkStreamMetadata.Empty,
            "corr-1"
        );
        var replyRoute =
            requestId != 0 && (flags & 1) != 0
                ? new ZLinkBackendActorRouteContext(
                    default,
                    0,
                    1,
                    1,
                    1,
                    requestId,
                    flags,
                    "test-reply-capability"
                )
                : default;
        return
        [
            new ZLinkBackendActorPart(
                actorRef,
                // The runtime's own node rid: these parts model a locally
                // relayed session frame (a differing rid now means a remote
                // session node and takes the relay plane instead).
                sourceNode,
                sourceSession,
                requestId,
                flags,
                Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                true,
                RouteContext: replyRoute,
                RequestSource: AcceptedRequestSource(sourceNode)
            ),
            new ZLinkBackendActorPart(
                actorRef,
                sourceNode,
                sourceSession,
                requestId,
                flags,
                malformedPayload
                    ? Message.From("{")
                    : Message.From(ZLinkEnvelopeCodec.EncodeJsonBytes(value, typeof(string))),
                false,
                RouteContext: replyRoute,
                RequestSource: AcceptedRequestSource(sourceNode)
            ),
        ];
    }

    // The dispatch pump records the sender's source owner values when this owner accepts the
    // frame (Location runtime §9.3); parts injected in its place carry the recorded values.
    private static ZLinkServiceWireCodec.RequestSourceFence AcceptedRequestSource(
        RoutingId sourceNode
    ) => new("accepted-source-owner", 1, sourceNode, 1);

    private static (ZlinkStreamHeader Header, T Payload) DecodeReplyFrame<T>(byte[] frame)
    {
        var headerSize = BinaryPrimitives.ReadUInt16BigEndian(frame.AsSpan(0, 2));
        var payloadSize = BinaryPrimitives.ReadUInt32BigEndian(frame.AsSpan(2, 4));
        var header = ZLinkStreamProtocolDefaults.DecodeHeader(frame.AsMemory(6, headerSize));
        var payload =
            JsonSerializer.Deserialize<T>(
                frame.AsSpan(6 + headerSize, checked((int)payloadSize)),
                ZLinkJsonSerializerOptions.Default
            ) ?? throw new InvalidOperationException("Reply payload was null.");
        return (header, payload);
    }

    private static ZlinkStreamHeader DecodeFrameHeader(byte[] frame)
    {
        var headerSize = BinaryPrimitives.ReadUInt16BigEndian(frame.AsSpan(0, 2));
        return ZLinkStreamProtocolDefaults.DecodeHeader(frame.AsMemory(6, headerSize));
    }

    // RouteMesh 10.0.0 delivers routed traffic to the entry spot dispatch pump as a
    // framework-owned ZLinkBackendRouteReceived (the node pump drains Core claims
    // into these records). The record owns the encoded parts and is disposed by the
    // dispatch path, so we mint fresh parts per call and hand them straight over.
    private static ZLinkBackendRouteReceived CreateRoutedReceived(string value)
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Command,
            "entry-channel",
            nameof(ProbeRouteMessage)
        );
        var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
            header,
            new ProbeRouteMessage(value),
            null
        );
        return new ZLinkBackendRouteReceived(
            parts,
            sourceNodeRid: RoutingId.From("route-source-node"),
            spotId: "route-receiver-spot",
            requestSeq: null,
            reply: null
        );
    }

    private sealed class DispatchProbe
    {
        public Exception? SecondSendFailure { get; init; }
        public Func<ValueTask>? OnDisconnect { get; init; }

        public ConcurrentQueue<string> Events { get; } = new();

        public TaskCompletionSource ActorAFirstStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ActorASecondStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ActorBStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseActorAFirst { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask HandleSendAsync(
            ProbeActor actor,
            string message,
            CancellationToken cancellationToken
        )
        {
            Events.Enqueue($"{actor.ActorId}:{message}:start");

            if (actor.ActorId == "actor-a" && message == "first")
            {
                ActorAFirstStarted.SetResult();
                await ReleaseActorAFirst.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                Events.Enqueue($"{actor.ActorId}:{message}:end");
                return;
            }

            if (actor.ActorId == "actor-a" && message == "second")
            {
                ActorASecondStarted.SetResult();
                if (SecondSendFailure is { } failure)
                    throw failure;
            }

            if (actor.ActorId == "actor-b")
                ActorBStarted.SetResult();
        }
    }

    internal class ProbeActor(string actorId, IZLinkActorContext? context = null) : IZLinkActor
    {
        internal int OwnedDisconnectCalls { get; set; }
        internal Exception? DisconnectFailure { get; set; }

        internal Action? OnRequest { get; set; }

        // Test-only convenience identity for dispatch fixtures that do not create a runtime Context.
        public string ActorId { get; } = actorId;

        public IZLinkActorContext Context { get; } = context ?? new TestActorContext(actorId);
        public TaskCompletionSource<ZLinkActorJoinCompletion> JoinCompletion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Func<ValueTask>? JoinCompletionCallback { get; set; }

        internal Func<
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity,
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity,
            CancellationToken,
            ValueTask<string?>
        >? DuplicateBindCallback { get; set; }

        public ValueTask<string?> OnDuplicateBindAsync(
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity current,
            Zlink.Framework.Contracts.Actors.ZLinkSessionBindingIdentity incoming,
            CancellationToken cancellationToken = default
        ) =>
            DuplicateBindCallback?.Invoke(current, incoming, cancellationToken)
            ?? ValueTask.FromResult<string?>(null);

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken = default
        )
        {
            JoinCompletion.TrySetResult(completion);
            return JoinCompletionCallback?.Invoke() ?? ValueTask.CompletedTask;
        }
    }

    private sealed class ProbeActorFactory(Action<IZLinkActorContext>? onCreate = null)
        : IZLinkActorFactory<ProbeActor>
    {
        public ValueTask<ProbeActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            onCreate?.Invoke(context);
            return ValueTask.FromResult(new ProbeActor(context.ActorId, context));
        }
    }

    private sealed class CreationProbeActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;

        public void Configure() { }
    }

    private sealed class CreationProbeActorFactory : IZLinkActorFactory
    {
        public ValueTask<IZLinkActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Assert.False(string.IsNullOrWhiteSpace(context.ActorId));
            Assert.False(string.IsNullOrWhiteSpace(context.MeshName));
            Assert.NotEqual(0UL, context.ObjectGeneration);
            return ValueTask.FromResult<IZLinkActor>(new CreationProbeActor(context));
        }
    }

    private sealed class ControlledCreationProbe
    {
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ControlledCreationProbeActorFactory(ControlledCreationProbe probe)
        : IZLinkActorFactory
    {
        public async ValueTask<IZLinkActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            probe.Started.TrySetResult();
            await probe.Release.Task.WaitAsync(cancellationToken);
            return new CreationProbeActor(context);
        }
    }

    private sealed class FailingPublishActorLifecycle : IZLinkActorLocationLifecycle
    {
        public int ReleaseCalls { get; private set; }

        public Action? BeforeRelease { get; set; }

        public async ValueTask<
            ZLinkActorClaimActivation<TActor>
        > ExecuteActorClaimThenActivateAsync<TActor>(
            ZLinkMeshName meshName,
            string actorType,
            ZLinkActorId actorId,
            RoutingId nodeRid,
            Func<CancellationToken, ValueTask>? deactivate,
            Func<CancellationToken, ValueTask<TActor>> activate,
            CancellationToken cancellationToken,
            ZLinkActorClaimMode claimMode = ZLinkActorClaimMode.NewOwner
        )
            where TActor : class
        {
            _ = meshName;
            _ = actorType;
            _ = actorId;
            _ = nodeRid;
            _ = deactivate;
            _ = claimMode;
            return new ZLinkActorClaimActivation<TActor>(await activate(cancellationToken), null);
        }

        public ValueTask PublishActorRefAsync(
            ZLinkActorId actorId,
            ActorRef actorRef,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromException(new InvalidOperationException("publish failed"));

        public ValueTask ReleaseActorAsync(
            ZLinkActorId actorId,
            CancellationToken cancellationToken = default
        )
        {
            BeforeRelease?.Invoke();
            ReleaseCalls++;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FailOnceRemoveActorStore(IZLinkLocationRepository inner)
        : global::Zlink.Framework.UnitTests.ZLinkLocationStoreTestDouble
    {
        private int _removeAttempts;

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);

        public override ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public override ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListMeshNodesAsync(meshName, page, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAuthorityAsync(key, cancellationToken);

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            if (
                mutation is ZLinkAuthorityMutation.Delete
                && Interlocked.Increment(ref _removeAttempts) == 1
            )
                return ValueTask.FromException<ZLinkAuthorityCompareExchangeResult>(
                    new InvalidOperationException("release failed")
                );

            return inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );
        }

        public override ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public override ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        ) => inner.PrepareAggregateAsync(request, cancellationToken);

        public override ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.CommitAggregateAsync(fence, cancellationToken);

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.AbortAggregateAsync(fence, cancellationToken);
    }

    private sealed class ProbeEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<ProbeRouteHandler>();
            Context.Handlers.AddHandler<ProbeActorSendHandler>("first");
            Context.Handlers.AddHandler<ProbeActorSendHandler>("second");
            Context.Handlers.AddHandler<ProbeActorRequestHandler>("request");
            Context.Handlers.AddHandler<ProbeActorFlowJoinRequestHandler>("flow-join");
            Context.Handlers.AddHandler<ProbeActorDestroyRequestHandler>("destroy-request");
            Context.Handlers.AddHandler<ProbeActorThrowingRequestHandler>("throw");
        }
    }

    private sealed class ProbeInstanceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;
    }

    private sealed class EmptyUserSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
    }

    private enum SchedulerProbePublishMode
    {
        Commit,
        DurablyAborted,
        Unknown,
    }

    private sealed class SchedulerProbeTarget(
        Func<IZLinkLocationRepository> authorityStore,
        SchedulerProbePublishMode publishMode,
        bool stageReturnsWithoutCutover = false
    ) : IZLinkSpotRetireTarget
    {
        private ZLinkPreparedSpotRetireStaging? _staging;

        internal Action? BeforeFreezeBoundary { get; set; }
        internal int StageCalls { get; private set; }
        internal int PublishCalls { get; private set; }
        internal int AbortCalls { get; private set; }

        public ValueTask<ZLinkSpotRetireReservation?> TryReserveAsync(
            ZLinkSpotRetireInventory inventory,
            ZLinkRelocationTargetSelection selection,
            CancellationToken cancellationToken
        )
        {
            _ = selection;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult<ZLinkSpotRetireReservation?>(
                new ZLinkSpotRetireReservation(
                    inventory,
                    new ZLinkMeshNodeDescriptorKey(inventory.MeshName, inventory.SourceNodeRid),
                    inventory.SourceNodeLifecycleGeneration,
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.UserSpot,
                            inventory.StableType,
                            1
                        )
                    ),
                    inventory.SourceOwner
                )
            );
        }

        public async ValueTask StageAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkPreparedSpotRetireStaging relocation,
            Func<ValueTask<IReadOnlyList<ZLinkRelocationQueuedJob>>> freezeBoundary,
            Action cutoverTerminal,
            DateTimeOffset deadline,
            CancellationToken cancellationToken
        )
        {
            _ = reservation;
            StageCalls++;
            BeforeFreezeBoundary?.Invoke();
            await freezeBoundary();
            _staging = relocation;
            if (stageReturnsWithoutCutover)
                return;
            // An indeterminate Stage result requires authority reconciliation.
            throw new OperationCanceledException(
                "The Stage acknowledgement was not observed.",
                cancellationToken
            );
        }

        public async ValueTask<ulong> PublishAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            DateTimeOffset restoreDeadline,
            CancellationToken cancellationToken
        )
        {
            _ = restoreDeadline;
            PublishCalls++;
            cancellationToken.ThrowIfCancellationRequested();
            switch (publishMode)
            {
                case SchedulerProbePublishMode.DurablyAborted:
                    throw new ZLinkCanonicalRelocationDurablyAbortedException(
                        "The target durably aborted the aggregate."
                    );
                case SchedulerProbePublishMode.Unknown:
                    throw new InvalidOperationException("The target authority result is unknown.");
                case SchedulerProbePublishMode.Commit:
                    break;
                default:
                    throw new InvalidOperationException(
                        "The scheduler probe publish mode is invalid."
                    );
            }

            var staging =
                _staging
                ?? throw new InvalidOperationException(
                    "The scheduler probe has no staged aggregate."
                );
            var request = new ZLinkAggregateRelocationRequest(
                relocation.Envelope.AggregateId,
                relocation.Envelope.AggregateGeneration,
                1,
                staging.Participants,
                reservation.TargetDescriptor,
                reservation.TargetDescriptorLifecycleGeneration,
                reservation.Capacity,
                reservation.TargetOwner,
                new ZLinkAuthorityRelocation.CoordinatorFence(
                    reservation.Inventory.SourceNodeRid.ToHex(),
                    reservation.Inventory.SourceNodeLifecycleGeneration,
                    reservation.Inventory.SourceOwner.OwnerId,
                    checked((ulong)reservation.Inventory.SourceOwner.LeaseGeneration),
                    staging
                        .Participants.Single(participant =>
                            participant.Envelope.ObjectKind == ZLinkPlacementObjectKind.UserSpot
                        )
                        .ExpectedStoreVersion
                ),
                relocation.Envelope
            );
            var store = authorityStore();
            var coordinator = new ZLinkAggregateRelocationCoordinator(
                new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
                store
            );
            _ = await coordinator
                .PublishAsync(request, CancellationToken.None)
                .ConfigureAwait(false);
            var spotKey = relocation
                .Envelope.Participants.Single(static participant =>
                    participant.ObjectKind
                        is ZLinkPlacementObjectKind.UserSpot
                            or ZLinkPlacementObjectKind.InstanceSpot
                )
                .AuthorityKey;
            var read = await store
                .ReadAuthorityAsync(spotKey, CancellationToken.None)
                .ConfigureAwait(false);
            return read is ZLinkAuthorityReadResult.Found found
                ? found.Snapshot.AuthorityOwnerGeneration
                : throw new InvalidOperationException(
                    "The scheduler probe published no SPOT authority."
                );
        }

        public ValueTask AbortAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateFence? fence
        )
        {
            _ = reservation;
            _ = fence;
            AbortCalls++;
            return ValueTask.CompletedTask;
        }

        public ValueTask RelayCommittedAsync(
            ZLinkSpotRetireReservation reservation,
            ZLinkAggregateRelocationPublished relocation,
            IReadOnlyList<ZLinkAcceptedWorkRecord> held,
            CancellationToken cancellationToken
        )
        {
            _ = reservation;
            _ = relocation;
            _ = held;
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class PerActorClosingProbeSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        internal TaskCompletionSource<ZLinkSpotCloseReason> ClosingInvoked { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken cleanupCancellationToken
        )
        {
            cleanupCancellationToken.ThrowIfCancellationRequested();
            ClosingInvoked.TrySetResult(closing.Reason);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SourceLeaveProbeSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        internal int LeaveCount { get; private set; }
        internal TaskCompletionSource FirstLeave { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken)
        {
            LeaveCount++;
            FirstLeave.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ClosingTeardownOrderProbe
    {
        internal bool ClosingInvoked { get; set; }
        internal bool ScopeDisposed { get; set; }
        internal bool ClosingPrecededScopeDisposal { get; set; }
    }

    private sealed class ClosingTeardownDependency(ClosingTeardownOrderProbe order)
        : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            order.ScopeDisposed = true;
            order.ClosingPrecededScopeDisposal = order.ClosingInvoked;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ClosingTeardownProbeSpot(
        IZLinkSpotContext context,
        ClosingTeardownOrderProbe order
    ) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken cleanupCancellationToken
        )
        {
            cleanupCancellationToken.ThrowIfCancellationRequested();
            Assert.Equal(ZLinkSpotCloseReason.RelocationOut, closing.Reason);
            order.ClosingInvoked = true;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RelocationReadyProbeSpot(
        ZLinkUserSpotActivation activation,
        bool failFirstRelocatedCallback = false
    ) : IZLinkSpot
    {
        private int _relocatedCallbackCount;

        public IZLinkSpotContext Context { get; } = activation;

        internal TaskCompletionSource<ZLinkSpotRelocationReadyCompletion> NextCompletion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int RelocatedCallbackCount => Volatile.Read(ref _relocatedCallbackCount);

        internal List<bool> AdmissionWasClosed { get; } = [];

        public ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            _ = cancellationToken;
            AdmissionWasClosed.Add(!activation.IsRelocationReady);
            if (completion.Outcome == ZLinkSpotRelocationReadyOutcome.Relocated)
            {
                var count = Interlocked.Increment(ref _relocatedCallbackCount);
                if (failFirstRelocatedCallback && count == 1)
                    throw new InvalidOperationException("relocation-ready callback retry probe");
            }

            NextCompletion.TrySetResult(completion);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class BlockingCreateSpot(
        IZLinkSpotContext context,
        BlockingSpotCreateProbe probe
    ) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = request;
            probe.Started.TrySetResult();
            if (probe.Create is { } create)
                return await create(cancellationToken).ConfigureAwait(false);
            await probe.Release.Task.ConfigureAwait(false);
            return ZLinkSpotCreateResponse.Accept();
        }
    }

    private sealed class BlockingSpotCreateProbe
    {
        public Func<CancellationToken, ValueTask<ZLinkSpotCreateResponse>>? Create { get; init; }

        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class DeadlineActorJoinSpot(
        IZLinkSpotContext context,
        BlockingActorJoinProbe probe
    ) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            probe.Started.TrySetResult();
            await probe.Release.Task.WaitAsync(cancellationToken);
            return ZLinkSpotActorJoinResult.Reject();
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class BlockingActorJoinSpot(
        IZLinkSpotContext context,
        BlockingActorJoinProbe probe
    ) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = actorId;
            _ = request;
            _ = cancellationToken;
            probe.ActorJoinWasLifecycle = ZLinkSerialTurn.Current?.LifecycleOwner is not null;
            probe.Started.TrySetResult();
            await probe.Release.Task.ConfigureAwait(false);
            return ZLinkSpotActorJoinResult.Accept();
        }

        public ValueTask OnJoinedActorAsync(ProbeActor actor, CancellationToken cancellationToken)
        {
            probe.JoinedWasLifecycle = ZLinkSerialTurn.Current?.LifecycleOwner is not null;
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class BlockingActorJoinProbe
    {
        public bool ActorJoinWasLifecycle { get; set; }

        public bool JoinedWasLifecycle { get; set; }

        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ScopeCleanupEntrySpot(
        IZLinkEntrySpotContext context,
        BlockingScopeDependency dependency
    ) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        private BlockingScopeDependency Dependency { get; } = dependency;
    }

    private sealed class BlockingDisposeEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<BlockingDisposeRouteHandler>();
        }
    }

    private sealed class BlockingDisposeRouteHandler(BlockingDisposeRouteProbe probe)
        : IZLinkSpotPacketHandler<BlockingDisposeEntrySpot, ProbeRouteMessage>
    {
        public async ValueTask HandleAsync(
            BlockingDisposeEntrySpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        )
        {
            probe.ExecutionToken = cancellationToken;
            probe.Started.TrySetResult();
            await probe.Release.Task.ConfigureAwait(false);
        }
    }

    private sealed class BlockingDisposeRouteProbe
    {
        public CancellationToken ExecutionToken { get; set; }

        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class BlockingScopeDependency(BlockingScopeCleanup cleanup) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            _ = Interlocked.Increment(ref cleanup.DisposeCount);
            cleanup.Started.TrySetResult();
            await cleanup.Release.Task.ConfigureAwait(false);
            throw new InvalidOperationException("scope cleanup failed");
        }
    }

    private sealed class BlockingScopeCleanup
    {
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int DisposeCount;
    }

    private sealed class LocalEntryJoinProbe
    {
        public Func<CancellationToken, ValueTask> LeaveHandler { get; set; } =
            static _ => ValueTask.CompletedTask;
        public Func<CancellationToken, ValueTask<ZLinkSpotActorJoinResult>> Handler { get; set; } =
            _ => ValueTask.FromResult(ZLinkSpotActorJoinResult.Reject());

        public Func<
            IZLinkEntrySpotContext,
            ProbeActor,
            CancellationToken,
            ValueTask
        > JoinedHandler { get; set; } = static (_, _, _) => ValueTask.CompletedTask;
    }

    private sealed class EntryReturnSourceSpot(IZLinkSpotContext context, LocalEntryJoinProbe probe)
        : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            probe.LeaveHandler(cancellationToken);
    }

    private sealed class LocalJoinProbeEntrySpot(
        IZLinkEntrySpotContext context,
        LocalEntryJoinProbe probe
    ) : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = actorId;
            _ = request;
            return probe.Handler(cancellationToken);
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => probe.JoinedHandler(Context, actor, cancellationToken);

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class JoinTargetSpot(IZLinkSpotContext context, FlowJoinProbe flowJoinProbe)
        : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = actorId;
            _ = request;
            _ = cancellationToken;
            flowJoinProbe.JoinFlow = ZLinkFlowContext.Current;
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class ActorJoinFlowProbeSpot : IZLinkSpot<ProbeActor>
    {
        public const string RawContentType = "application/octet-stream";

        public IZLinkSpotContext Context => throw new NotSupportedException();

        public string? ObservedFlowId { get; private set; }

        public ZLinkFlowOrigin? ObservedFlowOrigin { get; private set; }

        public string? ObservedRequest { get; private set; }

        public byte[]? ObservedRawRequest { get; private set; }

        public int JoinCalls { get; private set; }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = actorId;
            _ = cancellationToken;
            JoinCalls++;
            var flow = ZLinkFlowContext.Current;
            ObservedFlowId = flow?.FlowId;
            ObservedFlowOrigin = flow?.Origin;
            if (request.ContentType == RawContentType)
                ObservedRawRequest = request.Decode<byte[]>();
            else
                ObservedRequest = request.Decode<string>();
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept("join-reply"));
        }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class TimerProbeEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<BlockingProbeRouteHandler>();
        }
    }

    private sealed class PausedExecutionRecord : IZLinkObjectExecutionRecord
    {
        public ZLinkObjectExecutionStatus ExecutionStatus => ZLinkObjectExecutionStatus.Paused;
    }

    private sealed class EntryTimerSerialProbe
    {
        public ConcurrentQueue<string> Events { get; } = new();
        public TaskCompletionSource RouteStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseRoute { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource TimerStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class BlockingProbeRouteHandler(EntryTimerSerialProbe probe)
        : IZLinkSpotPacketHandler<TimerProbeEntrySpot, ProbeRouteMessage>
    {
        public async ValueTask HandleAsync(
            TimerProbeEntrySpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        )
        {
            probe.Events.Enqueue("route:start");
            probe.RouteStarted.TrySetResult();
            await probe.ReleaseRoute.Task.WaitAsync(cancellationToken);
            probe.Events.Enqueue("route:end");
        }
    }

    private sealed class EntryTimerProbeHandler(EntryTimerSerialProbe probe)
        : IZLinkSpotTimerHandler<TimerProbeEntrySpot>
    {
        public ValueTask HandleAsync(
            TimerProbeEntrySpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        )
        {
            probe.Events.Enqueue("timer:start");
            probe.TimerStarted.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed record ProbeRouteMessage(string Value);

    private sealed record ProbeReply(string Value);

    private sealed class RouteDispatchProbe
    {
        public TaskCompletionSource<string> Message { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class ProbeRouteHandler(RouteDispatchProbe probe)
        : IZLinkSpotPacketHandler<ProbeEntrySpot, ProbeRouteMessage>
    {
        public ValueTask HandleAsync(
            ProbeEntrySpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        )
        {
            _ = spot;
            _ = cancellationToken;
            probe.Message.SetResult(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ProbeActorSendHandler(DispatchProbe probe)
        : IZLinkEntrySpotActorSendHandler<ProbeEntrySpot, ProbeActor, string>
    {
        public ValueTask HandleAsync(
            ProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken cancellationToken
        ) => probe.HandleSendAsync(actor, message, cancellationToken);
    }

    private sealed class ProbeActorRequestHandler
        : IZLinkEntrySpotActorRequestHandler<ProbeEntrySpot, ProbeActor, string, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            ProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            _ = entrySpot;
            _ = context;
            _ = cancellationToken;
            actor.OnRequest?.Invoke();
            return ValueTask.FromResult(new ProbeReply($"{request}:{actor.ActorId}"));
        }
    }

    private sealed class ProbeActorFlowJoinRequestHandler(FlowJoinProbe probe)
        : IZLinkEntrySpotActorRequestHandler<ProbeEntrySpot, ProbeActor, string, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            ProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            _ = entrySpot;
            _ = context;
            actor.Context.JoinSpot(probe.TargetSpotId, request).Defer();
            return ValueTask.FromResult(new ProbeReply($"{request}:{actor.ActorId}"));
        }
    }

    private sealed class FlowJoinProbe
    {
        public string TargetSpotId { get; set; } = string.Empty;

        public ZLinkFlowValue? JoinFlow { get; set; }
    }

    private sealed class ProbeActorDestroyRequestHandler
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
            _ = context;
            await entrySpot.Context.DestroyActorAsync(actor, cancellationToken);
            return new ProbeReply($"{request}:{actor.ActorId}");
        }
    }

    private sealed class ProbeActorThrowingRequestHandler
        : IZLinkEntrySpotActorRequestHandler<ProbeEntrySpot, ProbeActor, string, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            ProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            _ = entrySpot;
            _ = actor;
            _ = context;
            _ = cancellationToken;
            throw new InvalidOperationException($"boom:{request}");
        }
    }

    private sealed record CapturedActorReply(
        ZLinkBackendActorRef Actor,
        RoutingId SourceNodeRid,
        RoutingId SourceSessionRid,
        ulong RequestId,
        uint Flags,
        IReadOnlyList<byte[]> Parts
    );

    private sealed class CapturingSpot : IZLinkBackendSpot, IZLinkBackendAuthorityObserver
    {
        public ulong LifecycleGeneration { get; set; } = 1;

        private Func<
            ZLinkBackendSpotDispatchInfo,
            (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
        >? _dispatchHandler;

        public RoutingId RoutingId { get; private set; } = RoutingId.From("entry-spot");

        public Action<RoutingId>? RoutingIdChanged { get; set; }

        public Func<ValueTask>? DisposeHandler { get; set; }

        public int DisposeCount { get; private set; }

        public ZLinkEnvelopeHeader? PublishedHeader { get; private set; }

        public TaskCompletionSource PublishCompleted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int? ActorJoinResultCode { get; private set; }

        public ZLinkEnvelopeHeader? ActorJoinReplyHeader { get; private set; }

        public byte[]? ActorJoinReplyMessageBytes { get; private set; }

        public SubmitResult SpotSendResult { get; set; } = SubmitResult.Backpressured;

        public Func<
            IReadOnlyList<Message>,
            IReadOnlyList<Message>
        >? SpotRequestHandler { get; set; }

        public Func<
            ZLinkRequestAdmission?,
            IReadOnlyList<Message>,
            ValueTask<ZLinkBackendRouteReceived>
        >? SpotRequestSubmissionHandler { get; set; }

        public ConcurrentQueue<RequestResult> SpotRequestResults { get; } = new();

        public List<(RoutingId NodeRid, string SpotId, ulong Generation)> SpotSends { get; } = [];

        public List<(RoutingId NodeRid, string SpotId, ulong Generation)> SpotRequests { get; } =
        [];

        public ulong LocalOwnerLeaseGeneration { get; private set; }

        public List<(
            ZLinkBackendActorRef Actor,
            ulong TargetNodeGeneration,
            ulong AuthorityOwnerGeneration,
            ulong OwnerLeaseGeneration
        )> ObservedActorAuthorities { get; } = [];

        public List<(
            RoutingId NodeRid,
            string SpotId,
            ulong ObjectGeneration,
            ulong TargetNodeGeneration,
            ulong AuthorityOwnerGeneration,
            ulong OwnerLeaseGeneration
        )> ObservedSpotAuthorities { get; } = [];

        public void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration) =>
            LocalOwnerLeaseGeneration = ownerLeaseGeneration;

        public void ObserveActorAuthority(
            ZLinkBackendActorRef actor,
            ulong targetNodeGeneration,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        ) =>
            ObservedActorAuthorities.Add(
                (actor, targetNodeGeneration, authorityOwnerGeneration, ownerLeaseGeneration)
            );

        public void ObserveSpotAuthority(
            RoutingId nodeRid,
            string spotId,
            ulong objectGeneration,
            ulong targetNodeGeneration,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        ) =>
            ObservedSpotAuthorities.Add(
                (
                    nodeRid,
                    spotId,
                    objectGeneration,
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration
                )
            );

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return DisposeHandler is { } handler ? handler() : ValueTask.CompletedTask;
        }

        public void SetRoutingId(RoutingId routingId)
        {
            RoutingId = routingId;
            RoutingIdChanged?.Invoke(routingId);
        }

        public void SetSubscription(string channelName, string topic) { }

        public ZLinkBackendSubscribeMessage? Subscribe(RecvFlags flags) => null;

        public ConcurrentQueue<ZLinkBackendRouteReceived> Routes { get; } = new();

        public ZLinkBackendRouteReceived? RecvRoute(RecvFlags flags) =>
            Routes.TryDequeue(out var received) ? received : null;

        public void OnDispatchEvent(
            Func<
                ZLinkBackendSpotDispatchInfo,
                (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain)
            > handler
        )
        {
            _dispatchHandler = handler;
            DispatchAttached?.Invoke();
        }

        public Action? DispatchAttached { get; init; }

        public bool DispatchHandlerAttached => _dispatchHandler is not null;

        public async ValueTask RaiseDispatch(ZLinkBackendSpotDispatchInfo info)
        {
            var dispatch = SubmitDispatch(info);
            if (dispatch.Drain is { } drain)
                await drain(CancellationToken.None).ConfigureAwait(false);
            await dispatch.Completion.ConfigureAwait(false);
        }

        public (ValueTask Completion, Func<CancellationToken, ValueTask>? Drain) SubmitDispatch(
            ZLinkBackendSpotDispatchInfo info
        ) =>
            (
                _dispatchHandler
                ?? throw new InvalidOperationException("Dispatch handler was not attached.")
            ).Invoke(info);

        public Func<
            IReadOnlyList<Message>,
            ValueTask<ZLinkBackendRouteReceived>
        >? ChannelRequestSubmissionHandler { get; set; }

        public ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
            string channelName,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            Pb.MetadataFrame? metadata = default,
            ZLinkRequestAdmission? requestAdmission = null
        ) =>
            ChannelRequestSubmissionHandler?.Invoke(parts)
            ?? ValueTask.FromException<ZLinkBackendRouteReceived>(
                new NotSupportedException("No channel request configured.")
            );

        public bool RequestToChannel(
            string channelName,
            Message message,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        ) => false;

        public bool RequestToChannel(
            string channelName,
            IReadOnlyList<Message> parts,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        ) => false;

        public SubmitResult SendToChannel(
            string channelName,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        ) => SubmitResult.Backpressured;

        public SubmitResult SendToChannel(
            string channelName,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        ) => SubmitResult.Backpressured;

        public void Publish(
            string channelName,
            string topic,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            _ = topic;
            _ = flags;
            PublishedHeader = ZLinkEnvelopeCodec.DecodeHeader(message);
            PublishCompleted.TrySetResult();
        }

        public void Publish(
            string channelName,
            string topic,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            _ = topic;
            _ = flags;
            PublishedHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
            PublishCompleted.TrySetResult();
        }

        public SubmitResult SendToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            Message message,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            SpotSends.Add((targetRid, targetSpotId, spotGeneration));
            return SpotSendResult;
        }

        public SubmitResult SendToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata
        )
        {
            SpotSends.Add((targetRid, targetSpotId, spotGeneration));
            return SpotSendResult;
        }

        public ValueTask SendToSpotAsync(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            CancellationToken cancellationToken,
            Pb.MetadataFrame? metadata = default,
            Pb.InstanceRouteV1.Types.Case1? readyRoute = null
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            _ = readyRoute;
            var result = SendToSpot(
                targetRid,
                targetSpotId,
                spotGeneration,
                parts,
                flags,
                metadata
            );
            return result == SubmitResult.Ok
                ? ValueTask.CompletedTask
                : ValueTask.FromException(
                    new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result)
                );
        }

        public ValueTask<ZLinkBackendRouteReceived> RequestToSpotAsync(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            Pb.MetadataFrame? metadata = default,
            Pb.InstanceRouteV1.Types.Case1? readyRoute = null,
            Zlink.Framework.Runtime.Messaging.ZLinkRequestAdmission? requestAdmission = null
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            _ = flags;
            _ = timeout;
            _ = metadata;
            _ = readyRoute;
            if (SpotRequestSubmissionHandler is not null)
            {
                SpotRequests.Add((targetRid, targetSpotId, spotGeneration));
                return SpotRequestSubmissionHandler(requestAdmission, parts);
            }
            if (SpotRequestHandler is null)
                return ValueTask.FromException<ZLinkBackendRouteReceived>(
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
                );
            SpotRequests.Add((targetRid, targetSpotId, spotGeneration));
            var result = SpotRequestResults.TryDequeue(out var configured)
                ? configured
                : RequestResult.Ok;
            return result == RequestResult.Ok
                ? ValueTask.FromResult(
                    new ZLinkBackendRouteReceived(SpotRequestHandler(parts), null, null, null, null)
                )
                : ValueTask.FromException<ZLinkBackendRouteReceived>(
                    new ZlinkRequestException((ZlinkRequestException.ErrorCode)(int)result)
                );
        }

        public bool RequestToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            Message message,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            if (SpotRequestHandler is null)
                return false;
            SpotRequests.Add((targetRid, targetSpotId, spotGeneration));
            var result = SpotRequestResults.TryDequeue(out var configured)
                ? configured
                : RequestResult.Ok;
            callback(result, result == RequestResult.Ok ? SpotRequestHandler([message]) : []);
            return true;
        }

        public bool RequestToSpot(
            RoutingId targetRid,
            string targetSpotId,
            ulong spotGeneration,
            IReadOnlyList<Message> parts,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan? timeout,
            Pb.MetadataFrame? metadata
        )
        {
            if (SpotRequestHandler is null)
                return false;
            SpotRequests.Add((targetRid, targetSpotId, spotGeneration));
            var result = SpotRequestResults.TryDequeue(out var configured)
                ? configured
                : RequestResult.Ok;
            callback(result, result == RequestResult.Ok ? SpotRequestHandler(parts) : []);
            return true;
        }

        public ZLinkBackendActorJoinRequest? RecvActorJoin(RecvFlags flags) => null;

        public ZLinkBackendSpotActorLifecycleEvent? RecvActorLifecycle(RecvFlags flags) => null;

        public void ReplyActorJoin(
            ZLinkBackendActorJoinRequest request,
            int joinResultCode,
            Message reply
        )
        {
            _ = request;
            ActorJoinResultCode = joinResultCode;
            ActorJoinReplyHeader = null;
            ActorJoinReplyMessageBytes = reply.AsReadOnlyMemory().ToArray();
        }

        public void ReplyActorJoin(
            ZLinkBackendActorJoinRequest request,
            int joinResultCode,
            IReadOnlyList<Message> parts
        )
        {
            _ = request;
            ActorJoinResultCode = joinResultCode;
            ActorJoinReplyHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
        }

        public void OnActorLifecycle(
            Action<ZLinkBackendSpotActorLifecycleInfo>? onJoin,
            Action<ZLinkBackendSpotActorLifecycleInfo>? onLeave
        ) { }
    }

    private sealed class RelaySessionHandlerRegistry : IZLinkSessionHandlerRegistry
    {
        public void AddHandler<THandler>()
            where THandler : class { }

        public void AddHandler<THandler>(string packetName)
            where THandler : class { }

        public ValueTask<bool> TryHandleAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(false);
    }

    private sealed class CountingStreamSocket : IZLinkBackendStreamSocket
    {
        private int _sendCount;
        private int _unreliableSendCount;

        internal int SendCount => Volatile.Read(ref _sendCount);

        internal int UnreliableSendCount => Volatile.Read(ref _unreliableSendCount);

        public bool TrySendUnreliable(
            RoutingId routingId,
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            ReadOnlySpan<byte> body
        )
        {
            Interlocked.Increment(ref _unreliableSendCount);
            return true;
        }

        public void Bind(string endpoint) { }

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            received = null;
            return false;
        }

        public Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Interlocked.Increment(ref _sendCount);
            payload.Dispose();
            return Task.CompletedTask;
        }

        public void DisconnectPeer(RoutingId routingId) { }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        )
        {
            Interlocked.Increment(ref _sendCount);
            return true;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RelayStreamSocket : IZLinkBackendStreamSocket
    {
        public void Bind(string endpoint) { }

        public void SetTlsServer(string certPath, string keyPath, bool requireClientCert) { }

        public bool RecvPacket(
            out ZLinkBackendStreamReceive? received,
            RecvFlags flags = RecvFlags.None
        )
        {
            received = null;
            return false;
        }

        public Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            payload.Dispose();
            return Task.CompletedTask;
        }

        public void DisconnectPeer(RoutingId routingId) { }

        public ValueTask BindActorAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask UnbindActorAsync(
            RoutingId sessionRid,
            string actorId,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public bool SendBoundActor(
            RoutingId sessionRid,
            string actorId,
            IReadOnlyList<Message> parts,
            SendFlags flags
        ) => true;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class AdvancingActorReadStore(IZLinkLocationStore inner, ManualTimeProvider time)
        : IZLinkLocationStore
    {
        internal TimeSpan AdvanceOnRead { get; set; }
        internal int AdvancedReadCount { get; private set; }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ReadAsync(key, cancellationToken);
            if (
                AdvanceOnRead > TimeSpan.Zero
                && key.Value.StartsWith("authority\0actor\0", StringComparison.Ordinal)
            )
            {
                var advance = AdvanceOnRead;
                AdvanceOnRead = TimeSpan.Zero;
                AdvancedReadCount++;
                time.AdvanceMonotonicOnly(advance);
            }
            return result;
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class DelayedLocationProviderStore(IZLinkLocationStore inner, TimeSpan delay)
        : IZLinkLocationStore
    {
        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key.Value.StartsWith("authority\0actor\0", StringComparison.Ordinal))
                await Task.Delay(delay, cancellationToken);
            return await inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class CanonicalJoinSpotNode : CapturingSpotNode, IZLinkBackendCanonicalActorJoin
    {
        public Action<ActorJoinCallback, TimeSpan>? CanonicalActorJoinHandler { get; init; }
        public ZLinkBackendCanonicalActorJoinRequest CanonicalRequest { get; private set; }

        public bool CanRequestCanonicalActorJoin(ZLinkBackendCanonicalActorJoinRequest request) =>
            CanonicalActorJoinHandler is not null;

        public bool RequestCanonicalActorJoin(
            ZLinkBackendCanonicalActorJoinRequest request,
            ActorJoinCallback callback,
            TimeSpan? timeout,
            out ulong correlation
        )
        {
            correlation = 1;
            CanonicalRequest = request;
            if (CanonicalActorJoinHandler is null)
                return false;
            CanonicalActorJoinHandler(callback, timeout!.Value);
            return true;
        }
    }

    private class CapturingSpotNode
        : IZLinkBackendSpotNode,
            IZLinkBackendAuthorityObserver,
            IZLinkBackendRequestSourceFenceObserver,
            IZLinkBackendLocalActorAuthorityReader,
            IZLinkBackendBoundSessionSend,
            IZLinkBackendBoundSessionBind
    {
        public List<(
            RoutingId SessionNodeRid,
            Pb.BoundSessionSend Record,
            byte[] Frame
        )> BoundSessionPushes { get; } = [];

        // The handler the Spot node runtime registers: the production wiring of record 36.
        public Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask>? BoundSessionSendHandler
        {
            get;
            private set;
        }

        public void SetBoundSessionSendHandler(
            Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask> handler
        ) => BoundSessionSendHandler = handler;

        public SubmitResult SendBoundSession(
            RoutingId sessionNodeRid,
            Pb.BoundSessionSend record,
            byte[] frame,
            CancellationToken cancellationToken,
            RoutingId sessionRid
        )
        {
            if (cancellationToken.IsCancellationRequested)
                return SubmitResult.Terminated;
            BoundSessionPushes.Add((sessionNodeRid, record, frame));
            return SubmitResult.Ok;
        }

        public ValueTask SendBoundSessionAsync(
            RoutingId sessionNodeRid,
            Pb.BoundSessionSend record,
            byte[] frame,
            CancellationToken cancellationToken,
            RoutingId sessionRid
        )
        {
            BoundSessionPushes.Add((sessionNodeRid, record, frame));
            return ValueTask.CompletedTask;
        }

        private IContext? actorRequestContext;
        private ZLinkBackendSpotNodeWrapper? actorRequestRegistryBackend;
        public ZLinkManagedMeshNode RequestOperations
        {
            get
            {
                if (ActorRequestNode is not null)
                    return ActorRequestNode.RequestOperations;
                if (actorRequestRegistryBackend is null)
                {
                    actorRequestContext = Systems.Zlink.Zlink.CreateContext();
                    var owner = new ZLinkManagedMeshNode(actorRequestContext, "entry");
                    owner.SetRoutingId(RoutingId);
                    actorRequestRegistryBackend = new ZLinkBackendSpotNodeWrapper(owner);
                    actorRequestRegistryBackend.ActivateIngress();
                }
                return actorRequestRegistryBackend.NativeNode;
            }
        }

        public int RuntimeContextDisposeCount;

        public Func<
            Pb.BoundSessionBind,
            TimeSpan,
            CancellationToken,
            ValueTask<Pb.RequestSpecificTail.Types.Case3?>
        >? CanonicalBindHandler { get; set; }
        private Func<
            RoutingId,
            ulong,
            Pb.BoundSessionBind,
            Action<RequestResult, uint, string?>,
            CancellationToken,
            ValueTask
        >? _bindHandler;

        public void SetBoundSessionBindHandler(
            Func<
                RoutingId,
                ulong,
                Pb.BoundSessionBind,
                Action<RequestResult, uint, string?>,
                CancellationToken,
                ValueTask
            > handler
        ) => _bindHandler = handler;

        public async ValueTask<Pb.RequestSpecificTail.Types.Case3?> BindBoundSessionAsync(
            Pb.BoundSessionBind request,
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            if (CanonicalBindHandler is { } handler)
                return await handler(request, timeout, cancellationToken);
            await _bindHandler!(
                RoutingId,
                MeshStatus().LifecycleGeneration,
                request,
                static (_, _, _) => { },
                cancellationToken
            );
            return request.Binding.Case1 is { } active
                ? new()
                {
                    BindingGeneration = active.BindingGeneration,
                    AuthorityOwnerGeneration = request.Actor.ExpectedAuthorityOwnerGeneration,
                }
                : null;
        }

        private readonly CapturingSpot _entrySpot = new();
        private readonly ConcurrentDictionary<
            (RoutingId, ulong),
            ZLinkServiceWireCodec.RequestSourceFence
        > _requestSources = new();
        private long _nextOperationId;

        private static readonly Task NoRouteChange = new TaskCompletionSource().Task;
        private const ulong StableRouteGeneration = 1;

        public ZLinkPeerRouteObservation ObservePeerRoute(
            RoutingId target,
            ulong lifecycleGeneration = 0
        ) => new(StableRouteGeneration, StableRouteGeneration, NoRouteChange);

        public CapturingSpotNode()
        {
            _entrySpot.RoutingIdChanged = routingId =>
                InitializationEvents.Enqueue($"entry-rid:{routingId}");
        }

        public ConcurrentQueue<string> InitializationEvents { get; } = new();

        public ulong LocalOwnerLeaseGeneration { get; private set; }

        public List<(
            ZLinkBackendActorRef Actor,
            ulong TargetNodeGeneration,
            ulong AuthorityOwnerGeneration,
            ulong OwnerLeaseGeneration
        )> ObservedActorAuthorities { get; } = [];

        public List<MeshNodePeer> AdmittedMeshPeers { get; } = [];

        private readonly Dictionary<
            ZLinkBackendActorRef,
            (ulong Authority, ulong Lease)
        > _localActorAuthorities = [];

        public List<(
            RoutingId NodeRid,
            string SpotId,
            ulong ObjectGeneration,
            ulong TargetNodeGeneration,
            ulong AuthorityOwnerGeneration,
            ulong OwnerLeaseGeneration
        )> ObservedSpotAuthorities { get; } = [];

        public RoutingId EntryRoutingId => _entrySpot.RoutingId;

        public MeshOperationId AllocateOperationId() =>
            new(1, checked((ulong)Interlocked.Increment(ref _nextOperationId)));

        public RoutingId PublisherRoutingId { get; private set; }

        public ulong RouterHighWaterMark { get; private set; }

        public TimeSpan? LastActorRequestTimeout { get; private set; }

        public CapturingSpot EntrySpotBackend => _entrySpot;

        public List<CapturingSpot> CreatedSpots { get; } = [];

        public Func<CapturingSpot>? CreatedSpotFactory { get; set; }

        public IActorCreateOperationTarget? ActorCreateOperationTarget { get; private set; }

        public IActorDestroyOperationTarget? ActorDestroyOperationTarget { get; private set; }

        public IUserSpotOperationTarget? UserSpotOperationTarget { get; private set; }

        public Func<ValueTask>? DisposeHandler
        {
            get => _entrySpot.DisposeHandler;
            set => _entrySpot.DisposeHandler = value;
        }

        public List<CapturedActorReply> NoBindReplies { get; } = [];

        public bool NoBindReplyAccepted { get; set; } = true;

        public List<(
            ZLinkBackendActorRef Actor,
            IReadOnlyList<byte[]> Parts
        )> BoundSessionReplies { get; } = [];

        public bool BoundSessionSendAccepted { get; set; } = true;

        public int BoundSessionSendAttempts { get; private set; }

        public ZlinkSubmitException.ErrorCode? BoundSessionSubmitFailure { get; set; }

        public Func<ValueTask>? BoundSessionSendBeforeResult { get; set; }

        public ulong LastBoundSessionBindingGeneration { get; private set; }

        private TaskCompletionSource? BoundSessionAdmission { get; set; }

        public void CompleteBoundSessionAdmission()
        {
            if (BoundSessionSendAccepted)
                BoundSessionAdmission?.TrySetResult();
        }

        public void SetActorCreateOperationTarget(IActorCreateOperationTarget target)
        {
            ActorCreateOperationTarget = target;
            InitializationEvents.Enqueue("actor-create-target");
        }

        public void SetActorDestroyOperationTarget(IActorDestroyOperationTarget target) =>
            ActorDestroyOperationTarget = target;

        public void SetUserSpotOperationTarget(IUserSpotOperationTarget target)
        {
            UserSpotOperationTarget = target;
            InitializationEvents.Enqueue("user-spot-target");
        }

        public void SetInstanceSpotActivationTarget(IInstanceSpotActivationTarget target)
        {
            _ = target;
            InitializationEvents.Enqueue("instance-spot-target");
        }

        public void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration) =>
            LocalOwnerLeaseGeneration = ownerLeaseGeneration;

        public void SetLocalRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source) { }

        public void ObserveRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source) =>
            _requestSources[(source.NodeRid, source.NodeGeneration)] = source;

        public ZLinkServiceWireCodec.RequestSourceFence? ResolveRequestSourceFence(
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration
        ) =>
            _requestSources.TryGetValue((sourceNodeRid, sourceNodeGeneration), out var source)
                ? source
                : null;

        public void SetRequestSourceAcceptance(IZLinkBackendRequestSourceAcceptance acceptance) { }

        public ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptRequestSourceAsync(
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ResolveRequestSourceFence(sourceNodeRid, sourceNodeGeneration));

        public void ObserveActorAuthority(
            ZLinkBackendActorRef actor,
            ulong targetNodeGeneration,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        ) =>
            ObservedActorAuthorities.Add(
                (actor, targetNodeGeneration, authorityOwnerGeneration, ownerLeaseGeneration)
            );

        public void ObserveSpotAuthority(
            RoutingId nodeRid,
            string spotId,
            ulong objectGeneration,
            ulong targetNodeGeneration,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        ) =>
            ObservedSpotAuthorities.Add(
                (
                    nodeRid,
                    spotId,
                    objectGeneration,
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration
                )
            );

        public ZLinkBackendActorJoinEntrySpotResult? EntrySpotJoinResult { get; set; }

        public IReadOnlyList<Message> EntrySpotJoinReplyParts { get; set; } = [];

        public Func<
            IReadOnlyList<Message>,
            ValueTask<ZLinkBackendRouteReceived>
        >? ChannelRequestSubmissionHandler
        {
            get => _entrySpot.ChannelRequestSubmissionHandler;
            set => _entrySpot.ChannelRequestSubmissionHandler = value;
        }

        public Exception? NodeRequestFailure { get; set; }

        public Func<
            IReadOnlyList<Message>,
            TimeSpan,
            ValueTask<ZLinkBackendRouteReceived>
        >? NodeRequestHandler { get; set; }

        public int NodeRequestAttempts { get; private set; }

        public RoutingId LastNodeSendTarget { get; private set; }

        public SendFlags LastNodeSendFlags { get; private set; }

        public Pb.MetadataFrame? LastNodeSendMetadata { get; private set; }

        public IReadOnlyList<byte[]> LastNodeSendParts { get; private set; } = [];

        public ConcurrentQueue<SubmitResult> NodeSendResults { get; } = new();

        public Func<CancellationToken, ValueTask>? NodeSendAsyncHandler { get; set; }

        public Exception? NodeSendAsyncFailure { get; set; }

        public ConcurrentQueue<Exception> NodeSendAsyncFailures { get; } = new();

        public List<IReadOnlyList<byte[]>> NodeSendAttempts { get; } = [];

        public Action? OnNodeSendAttemptCountPublished { get; set; }

        public Action<IReadOnlyList<byte[]>>? OnNodeSend { get; set; }

        public int NodeSendAsyncCalls { get; private set; }

        public RoutingId LastNodeRequestTarget { get; private set; }

        public SendFlags LastNodeRequestFlags { get; private set; }

        public Pb.MetadataFrame? LastNodeRequestMetadata { get; private set; }

        public Func<
            IReadOnlyList<Message>,
            (ZLinkBackendActorJoinResult Result, IReadOnlyList<Message> Reply)
        >? ActorJoinHandler { get; set; }

        public bool DeferActorJoinCallback { get; set; }

        public ActorJoinCallback? DeferredActorJoinCallback { get; private set; }

        public Exception? ActorJoinSubmitFailure { get; set; }

        public IReadOnlyList<Message>? ActorJoinSubmittedParts { get; private set; }

        public bool DeferEntrySpotJoinCallback { get; set; }

        public ActorJoinEntrySpotCallback? DeferredEntrySpotJoinCallback { get; private set; }

        public RoutingId LastActorJoinTargetNodeRid { get; private set; }

        public string LastActorJoinTargetSpotId { get; private set; } = string.Empty;

        public SendFlags LastActorSendFlags { get; private set; }

        public bool ActorSendAccepted { get; set; }

        public Func<Task>? BeforeActorSendAsync { get; set; }

        public SubmitResult? ActorSendResult { get; set; }

        public List<(ZLinkBackendActorRef Actor, IReadOnlyList<byte[]> Parts)> ActorSends { get; } =
        [];

        public SubmitResult SpotSendResult
        {
            get => _entrySpot.SpotSendResult;
            set => _entrySpot.SpotSendResult = value;
        }

        public Func<IReadOnlyList<Message>, IReadOnlyList<Message>>? SpotRequestHandler
        {
            get => _entrySpot.SpotRequestHandler;
            set => _entrySpot.SpotRequestHandler = value;
        }

        public Func<
            ZLinkRequestAdmission?,
            IReadOnlyList<Message>,
            ValueTask<ZLinkBackendRouteReceived>
        >? SpotRequestSubmissionHandler
        {
            get => _entrySpot.SpotRequestSubmissionHandler;
            set => _entrySpot.SpotRequestSubmissionHandler = value;
        }

        public ConcurrentQueue<RequestResult> SpotRequestResults => _entrySpot.SpotRequestResults;

        public IReadOnlyList<(RoutingId NodeRid, string SpotId, ulong Generation)> SpotSends =>
            _entrySpot.SpotSends;

        public IReadOnlyList<(RoutingId NodeRid, string SpotId, ulong Generation)> SpotRequests =>
            _entrySpot.SpotRequests;

        public List<(
            ZLinkBackendActorRef Actor,
            IReadOnlyList<byte[]> Parts
        )> ActorRequests { get; } = [];

        public Func<
            IReadOnlyList<Message>,
            IReadOnlyList<Message>
        >? ActorRequestHandler { get; set; }

        public Func<
            ZLinkRequestAdmission?,
            CancellationToken,
            IReadOnlyList<Message>,
            ValueTask<IReadOnlyList<Message>>
        >? ActorRequestSubmissionHandler { get; set; }

        public Func<Message>? LateActorReplyFactory { get; set; }

        private Action? LateActorRequestDelivery { get; set; }

        public void DeliverLateActorReply() =>
            (
                LateActorRequestDelivery
                ?? throw new InvalidOperationException("No late Actor reply is prepared.")
            )();

        public ConcurrentBag<ZLinkBackendActorRef> DestroyedActors { get; } = [];

        public ConcurrentQueue<string> LifecycleEvents { get; } = new();

        // Entry returns create Actors from separate Actor lanes, as a binding node allows.
        private readonly object _createdActorsGate = new();

        public List<ZLinkBackendActorRef> CreatedActors { get; } = [];

        public ZLinkBackendActorRef? ActorLookupResult { get; set; }

        public List<RoutingId> CreatedActorEntryRids { get; } = [];

        public Action<ZLinkBackendActorRef>? BeforeDestroy { get; set; }

        public Action? BeforeCreateReservedActor { get; set; }

        public Action<ZLinkBackendActorRef>? BeforeNoBindReply { get; set; }

        public Exception? DestroyFailure { get; set; }

        public Func<
            ZLinkBackendActorRef,
            CancellationToken,
            ValueTask
        >? DestroyHandler { get; set; }

        public ConcurrentQueue<bool> ForwardResults { get; } = new();

        public Action? BeforeForwardActorBoundSessionPart { get; set; }

        public ZLinkBackendActorRef? LastMessageFollowActor { get; private set; }

        public List<(bool HasMore, byte[] Payload)> MessageFollowParts { get; } = [];

        public TaskCompletionSource FinalPartAttempted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public RoutingId RoutingId { get; private set; }

        public Func<ValueTask>? NodeDisposeHandler { get; set; }

        public Func<
            RoutingId,
            ulong,
            string,
            string,
            ZLinkCreationOperationId,
            string,
            ReadOnlyMemory<byte>,
            ulong,
            TimeSpan,
            CancellationToken,
            ValueTask<(ActorCreateCompletion? Completion, IReadOnlyList<Message> Reply)>
        >? ActorCreateRemoteHandler { get; set; }

        public ValueTask<(
            ActorCreateCompletion? Completion,
            IReadOnlyList<Message> Reply
        )> CreateActorRemoteAsync(
            RoutingId targetNodeRid,
            ulong targetNodeGeneration,
            string actorId,
            string stableType,
            ZLinkCreationOperationId operation,
            string contentType,
            ReadOnlyMemory<byte> payload,
            ulong deadlineUnixMs,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) =>
            ActorCreateRemoteHandler?.Invoke(
                targetNodeRid,
                targetNodeGeneration,
                actorId,
                stableType,
                operation,
                contentType,
                payload,
                deadlineUnixMs,
                timeout,
                cancellationToken
            )
            ?? ValueTask.FromException<(ActorCreateCompletion?, IReadOnlyList<Message>)>(
                new NotSupportedException()
            );

        public async ValueTask DisposeAsync()
        {
            if (actorRequestRegistryBackend is not null)
                await actorRequestRegistryBackend.DisposeAsync();
            actorRequestContext?.Dispose();
            if (NodeDisposeHandler is not null)
                await NodeDisposeHandler();
        }

        public void SetRoutingId(RoutingId routingId)
        {
            RoutingId = routingId;
            InitializationEvents.Enqueue($"node-rid:{routingId}");
        }

        public void SetObjectRole(ZLinkMeshNodeObjectRole objectRole)
        {
            InitializationEvents.Enqueue($"object-role:{objectRole}");
        }

        public void SetPublisherRoutingId(RoutingId routingId)
        {
            PublisherRoutingId = routingId;
        }

        public void SetSubscriberRoutingId(RoutingId routingId) { }

        public void SetRouterBind(string endpoint)
        {
            InitializationEvents.Enqueue($"router-bind:{endpoint}");
        }

        public void SetRouterAdvertisedEndpoint(string endpoint) { }

        public void SetPubBind(string endpoint) { }

        public void ApplyRouterSocketConfig(ZLinkSocketConfig config)
        {
            RouterHighWaterMark = config.SendHighWaterMark;
        }

        public void ConnectPeer(string endpoint) { }

        public void ConnectPeer(
            RoutingId peerRid,
            string endpoint,
            string expectedSecurityIdentity
        ) { }

        public bool TryConnectPeerAuto(
            RoutingId? peerRid,
            string endpoint,
            string expectedSecurityIdentity,
            ulong? expectedLifecycleGeneration
        ) => true;

        public void SetPeerExpectation(
            RoutingId peerRid,
            string endpoint,
            string expectedSecurityIdentity,
            ulong expectedLifecycleGeneration
        ) { }

        public void RemovePeerExpectation(RoutingId peerRid, string endpoint) { }

        public void DisconnectPeer(string endpoint) { }

        public void DisconnectPeerLifetime(
            RoutingId peerRid,
            string endpoint,
            ulong lifecycleGeneration
        ) { }

        public IZLinkBackendSpot CreateSpot()
        {
            var spot = CreatedSpotFactory?.Invoke() ?? new CapturingSpot();
            spot.SetRoutingId(PublisherRoutingId);
            CreatedSpots.Add(spot);
            return spot;
        }

        public IZLinkBackendSpot GetOrCreateSpot(string targetSpotId, out bool created)
        {
            var lifecycleGeneration = BeforeGetOrCreateSpot?.Invoke(targetSpotId);
            created = true;
            var spot = CreatedSpotFactory?.Invoke() ?? new CapturingSpot();
            if (lifecycleGeneration is { } generation && spot is CapturingSpot capturing)
                capturing.LifecycleGeneration = generation;
            spot.SetRoutingId(RoutingId.From(targetSpotId));
            CreatedSpots.Add(spot);
            return spot;
        }

        public Func<string, ulong>? BeforeGetOrCreateSpot { get; set; }

        public IZLinkBackendSpot GetOrCreateReservedSpot(
            string targetSpotId,
            ulong objectGeneration,
            ulong authorityOwnerGeneration,
            out bool created
        )
        {
            _ = authorityOwnerGeneration;
            var spot = (CapturingSpot)GetOrCreateSpot(targetSpotId, out created);
            spot.LifecycleGeneration = objectGeneration;
            return spot;
        }

        public Action<ZLinkBackendActorRef, ulong>? OnSetLocalActorAuthority { get; set; }

        public void SetLocalActorAuthority(
            ZLinkBackendActorRef actor,
            ulong authorityOwnerGeneration,
            ZLinkRelocationOrigin? origin = null
        )
        {
            if (!_localActorAuthorities.TryGetValue(actor, out var current))
                current = default;
            _localActorAuthorities[actor] = (
                authorityOwnerGeneration,
                current.Lease == 0 ? LocalOwnerLeaseGeneration : current.Lease
            );
            OnSetLocalActorAuthority?.Invoke(actor, authorityOwnerGeneration);
        }

        public void SetLocalActorAuthorityFence(
            ZLinkBackendActorRef actor,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        ) => _localActorAuthorities[actor] = (authorityOwnerGeneration, ownerLeaseGeneration);

        public Action<int, ZLinkBackendActorRef>? AfterLocalActorAuthorityRead { get; set; }

        private int _localActorAuthorityReadCount;

        public bool TryGetLocalActorAuthority(
            ZLinkBackendActorRef actor,
            out ulong authorityOwnerGeneration,
            out ulong ownerLeaseGeneration
        )
        {
            if (_localActorAuthorities.TryGetValue(actor, out var authority))
            {
                authorityOwnerGeneration = authority.Authority;
                ownerLeaseGeneration = authority.Lease;
                AfterLocalActorAuthorityRead?.Invoke(
                    Interlocked.Increment(ref _localActorAuthorityReadCount),
                    actor
                );
                return authorityOwnerGeneration != 0 && ownerLeaseGeneration != 0;
            }
            authorityOwnerGeneration = 0;
            ownerLeaseGeneration = 0;
            return false;
        }

        public ZLinkSpotNodeStatus Status() =>
            new(
                "entry",
                "inproc://entry",
                RoutingId,
                ZLinkSpotNodeState.Ready,
                0,
                0,
                0,
                0,
                0,
                0,
                0
            );

        public IReadOnlyList<ZLinkSpotNodePeerEntry> Peers() => [];

        public ulong LifecycleGeneration { get; init; } = 1;

        public (
            MeshNodeState State,
            RoutingId RoutingId,
            IReadOnlyList<MeshNodePeer> Peers,
            IReadOnlyList<MeshPeerChannel>[] PeerChannels
        ) MeshTopology() => (MeshNodeState.Ready, RoutingId, MeshPeers(), []);

        public MeshNodeStatus MeshStatus() =>
            new(
                MeshNodeState.Ready,
                RoutingId,
                "entry",
                "inproc://entry",
                LifecycleGeneration,
                1,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0
            );

        public int MeshPeerSnapshotReads { get; private set; }

        public Action? OnMeshPeerSnapshot { get; set; }

        public ZLinkRouteMeshTargetClassification ClassifyLiveRouterTarget(RoutingId targetRid)
        {
            var peer = AdmittedMeshPeers.FirstOrDefault(peer => peer.RoutingId == targetRid);
            if (peer is null)
                return ZLinkRouteMeshTargetClassification.Unknown;
            if (peer.ObjectRole == ZLinkMeshNodeObjectRole.Client)
                return ZLinkRouteMeshTargetClassification.ObjectClientTarget;
            return peer.State == MeshPeerState.Admitted
                ? ZLinkRouteMeshTargetClassification.ReadyEligible
                : ZLinkRouteMeshTargetClassification.Unknown;
        }

        public IReadOnlyList<MeshNodePeer> MeshPeers()
        {
            MeshPeerSnapshotReads++;
            if (OnMeshPeerSnapshot is not { } observe)
                return AdmittedMeshPeers;
            var snapshot = AdmittedMeshPeers.ToArray();
            observe();
            return snapshot;
        }

        public IReadOnlyList<MeshPeerChannel> MeshPeerChannels(
            RoutingId peerRid,
            ulong lifecycleGeneration
        ) => [];

        public IMeshNodeMonitor OpenMeshMonitor(
            MeshMonitorEventMask events = MeshMonitorEventMask.All
        ) => new UnusedMeshNodeMonitor();

        public IReadOnlyList<ZLinkSpotNodeSubjectEntry> Subjects() => [];

        public List<string> AddedChannels { get; } = [];

        public Dictionary<string, uint> ChannelWeights { get; } = new();

        public int StartCount { get; private set; }

        public Action? NativeIngressOnStart { get; set; }

        public Action? ApplicationIngressOnActivation { get; set; }

        public bool ActorTargetReadyAtStart { get; private set; }

        public bool UserSpotTargetReadyAtStart { get; private set; }

        public bool NodeRouteReadyAtStart { get; private set; }

        public bool EntryDispatchReadyAtActivation { get; private set; }

        public Action<IReadOnlyList<ZLinkBackendRouteReceived>>? NodeRouteHandler
        {
            get;
            private set;
        }

        public void AddChannel(string channelName) => AddedChannels.Add(channelName);

        public void SetChannelWeight(string channelName, uint weight) =>
            ChannelWeights[channelName] = weight;

        public bool DrainingPublished { get; private set; }

        public void PublishDraining() => DrainingPublished = true;

        public void Start()
        {
            StartCount++;
            ActorTargetReadyAtStart = ActorCreateOperationTarget is not null;
            UserSpotTargetReadyAtStart = UserSpotOperationTarget is not null;
            NodeRouteReadyAtStart = NodeRouteHandler is not null;
            InitializationEvents.Enqueue("node-start");
            NativeIngressOnStart?.Invoke();
        }

        public void ActivateIngress()
        {
            EntryDispatchReadyAtActivation = _entrySpot.DispatchHandlerAttached;
            InitializationEvents.Enqueue("ingress-activate");
            ApplicationIngressOnActivation?.Invoke();
        }

        public void OnNodeRoute(
            Func<IReadOnlyList<ZLinkBackendRouteReceived>, CancellationToken, ValueTask> handler,
            ZLinkRuntimeTaskRunner taskRunner
        )
        {
            NodeRouteHandler = records => _ = handler(records, CancellationToken.None);
            InitializationEvents.Enqueue("node-route-handler");
        }

        private sealed class UnusedMeshNodeMonitor : IMeshNodeMonitor
        {
            public async ValueTask<bool> WaitAsync(CancellationToken token)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return false;
            }

            public MeshMonitorEvent? Recv(RecvFlags flags = RecvFlags.None) =>
                throw new NotSupportedException();

            public MeshMonitorStatus Status() => throw new NotSupportedException();

            public void Close() { }

            public void Dispose() { }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        public IZLinkBackendSpot EntrySpot()
        {
            InitializationEvents.Enqueue("entry-facade");
            return _entrySpot;
        }

        public ZLinkBackendActorRef CreateActor(string actorId, Message createRequest)
        {
            var actor = new ZLinkBackendActorRef(RoutingId, actorId, 1);
            lock (_createdActorsGate)
            {
                CreatedActors.Add(actor);
                CreatedActorEntryRids.Add(_entrySpot.RoutingId);
            }
            return actor;
        }

        public ZLinkBackendActorRef CreateReservedActor(
            string actorId,
            ulong objectGeneration,
            ulong authorityOwnerGeneration,
            Message createRequest
        )
        {
            _ = authorityOwnerGeneration;
            _ = createRequest;
            BeforeCreateReservedActor?.Invoke();
            var actor = new ZLinkBackendActorRef(RoutingId, actorId, objectGeneration);
            lock (_createdActorsGate)
            {
                CreatedActors.Add(actor);
                CreatedActorEntryRids.Add(_entrySpot.RoutingId);
            }
            return actor;
        }

        public Action? BeforeActorLookup { get; set; }

        public ZLinkBackendActorRef? ActorLookup(string actorId)
        {
            BeforeActorLookup?.Invoke();
            return ActorLookupResult;
        }

        public bool JoinActor(
            ZLinkBackendActorRef actor,
            RoutingId destNodeRid,
            string destSpotId,
            Message message,
            ZLinkBackendRequestCallback callback,
            TimeSpan? timeout
        ) => false;

        public bool JoinActor(
            ZLinkBackendActorRef actor,
            RoutingId destNodeRid,
            string destSpotId,
            IReadOnlyList<Message> parts,
            ActorJoinCallback callback,
            TimeSpan? timeout
        )
        {
            _ = actor;
            _ = timeout;
            ActorJoinSubmittedParts = parts;
            if (ActorJoinSubmitFailure is { } failure)
                throw failure;
            if (DeferActorJoinCallback)
            {
                LastActorJoinTargetNodeRid = destNodeRid;
                LastActorJoinTargetSpotId = destSpotId;
                DeferredActorJoinCallback = callback;
                return true;
            }
            if (ActorJoinHandler is null)
                return false;
            LastActorJoinTargetNodeRid = destNodeRid;
            LastActorJoinTargetSpotId = destSpotId;
            var (result, reply) = ActorJoinHandler(parts);
            callback(result, reply);
            return true;
        }

        public bool JoinActorEntrySpot(
            ZLinkBackendActorRef actor,
            RoutingId destNodeRid,
            Message request,
            ActorJoinEntrySpotCallback callback,
            TimeSpan? timeout
        )
        {
            LastActorJoinTargetNodeRid = destNodeRid;
            if (DeferEntrySpotJoinCallback)
            {
                DeferredEntrySpotJoinCallback = callback;
                return true;
            }
            if (EntrySpotJoinResult is not { } result)
                return false;

            callback(result, EntrySpotJoinReplyParts);
            return true;
        }

        public async ValueTask DestroyActorAsync(
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            BeforeDestroy?.Invoke(actor);
            DestroyedActors.Add(actor);
            if (DestroyFailure is { } failure)
                throw failure;
            if (DestroyHandler is { } handler)
                await handler(actor, cancellationToken);
        }

        public ZLinkFrameworkRuntime? ActorPacketRuntime { get; set; }
        public List<IReadOnlyList<byte[]>> ActorPacketAttempts { get; } = [];
        public Queue<SubmitResult> ActorPacketResults { get; } = new();
        public int ActorPacketAsyncCalls { get; private set; }
        public RoutingId LastActorPacketTarget { get; private set; }
        public Func<byte[]?, Exception?, ValueTask>? ActorPacketTerminal { get; private set; }
        public Func<CancellationToken, ValueTask>? ActorPacketAsyncHandler { get; set; }
        public Exception? ActorPacketAsyncFailure { get; set; }
        public Queue<Exception> ActorPacketAsyncFailures { get; } = new();
        public Action? OnActorPacketAttemptCountPublished { get; set; }
        public Action<IReadOnlyList<byte[]>>? OnActorPacket { get; set; }

        public async ValueTask SubmitActorPacketAsync(
            RoutingId targetNodeRid,
            ulong targetNodeGeneration,
            Pb.ServiceRecord wire,
            IReadOnlyList<Message> parts,
            ulong correlation,
            TimeSpan timeout,
            Func<byte[]?, Exception?, ValueTask>? complete,
            CancellationToken cancellationToken,
            CancellationToken? boundLifetime = null,
            Func<Task>? reserveBoundReply = null,
            Action? releaseBoundReplyReservation = null
        )
        {
            ActorPacketAsyncCalls++;
            if (ActorPacketAsyncHandler is { } handler)
                await handler(cancellationToken);
            if (ActorPacketAsyncFailure is { } failure)
                throw failure;
            if (ActorPacketAsyncFailures.TryDequeue(out var nextFailure))
                throw nextFailure;
            LastActorPacketTarget = targetNodeRid;
            ActorPacketTerminal = complete;
            var payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts);
            IReadOnlyList<byte[]> snapshot = [wire.ToByteArray(), payload];
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ActorPacketAttempts.Add(snapshot);
                OnActorPacketAttemptCountPublished?.Invoke();
                OnActorPacket?.Invoke(snapshot);
                if (!ActorPacketResults.TryDequeue(out var result) || result == SubmitResult.Ok)
                    break;
                if (result != SubmitResult.Backpressured)
                    throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
                await Task.Yield();
            }
            if (targetNodeRid == RoutingId && ActorPacketRuntime is { } runtime)
            {
                var command =
                    correlation == 0
                        ? Pb.ServiceRecord.CommandOneofCase.ActorSend
                        : Pb.ServiceRecord.CommandOneofCase.ActorRequest;
                var decoded = ReadActorPacket(snapshot, command);
                var source = runtime.GetMeshNodeRuntime("entry").LocalRequestSource;
                _ = DeliverLocalAsync();

                async Task DeliverLocalAsync()
                {
                    try
                    {
                        await DispatchDecodedActorPacketAsync(
                            runtime,
                            decoded,
                            RoutingId,
                            source.NodeGeneration,
                            source,
                            0,
                            complete is null
                                ? null
                                : reply =>
                                {
                                    _ = complete(Assert.Single(reply).ToArray(), null);
                                    return SubmitResult.Ok;
                                },
                            cancellationToken
                        );
                    }
                    catch (Exception error) when (complete is not null)
                    {
                        await complete(null, error);
                    }
                }
            }
        }

        public SubmitResult SendToNode(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            SendFlags flags
        )
        {
            return SendToNode(targetNodeRid, parts, flags, default);
        }

        public SubmitResult SendToNode(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            Pb.MetadataFrame? metadata,
            Action<Exception>? failureObserver = null
        )
        {
            LastNodeSendTarget = targetNodeRid;
            LastNodeSendFlags = flags;
            LastNodeSendMetadata = metadata;
            var copied = CopyParts(parts);
            LastNodeSendParts = copied;
            if (OnNodeSendAttemptCountPublished is { } onNodeSendAttemptCountPublished)
            {
                NodeSendAttempts.Add(null!);
                onNodeSendAttemptCountPublished();
                NodeSendAttempts[^1] = copied;
            }
            else
            {
                NodeSendAttempts.Add(copied);
            }
            OnNodeSend?.Invoke(copied);
            return NodeSendResults.TryDequeue(out var result) ? result : SubmitResult.Ok;
        }

        public async ValueTask SendToNodeAsync(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            CancellationToken cancellationToken,
            Pb.MetadataFrame? metadata = default
        )
        {
            NodeSendAsyncCalls++;
            if (NodeSendAsyncHandler is { } handler)
                await handler(cancellationToken);
            if (NodeSendAsyncFailure is { } failure)
                throw failure;
            if (NodeSendAsyncFailures.TryDequeue(out var nextFailure))
                throw nextFailure;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var result = SendToNode(targetNodeRid, parts, flags, metadata);
                if (result == SubmitResult.Ok)
                    return;
                if (result != SubmitResult.Backpressured)
                    throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
                await Task.Yield();
            }
        }

        public bool RequestToNode(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            ZLinkBackendRequestCallback callback,
            SendFlags flags,
            TimeSpan timeout,
            Pb.MetadataFrame? metadata = default
        )
        {
            NodeRequestAttempts++;
            LastNodeRequestTarget = targetNodeRid;
            _ = parts;
            _ = callback;
            LastNodeRequestFlags = flags;
            _ = timeout;
            LastNodeRequestMetadata = metadata;
            throw NodeRequestFailure
                ?? new NotSupportedException(
                    "No node request result was configured for this test."
                );
        }

        public ValueTask<ZLinkBackendRouteReceived> RequestToOwnerNodeAsync(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) =>
            RequestToNodeDirectAsync(
                targetNodeRid,
                parts,
                SendFlags.None,
                timeout,
                cancellationToken,
                static reply => reply,
                static failure => failure
            );

        public async ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
            RoutingId targetNodeRid,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            Func<ZLinkBackendRouteReceived, TReply> decodeReply,
            Func<Exception?, Exception?> receive,
            Pb.MetadataFrame? metadata = default,
            Zlink.Framework.Runtime.Messaging.ZLinkRequestAdmission? requestAdmission = null
        )
        {
            TReply reply = default!;
            Exception? failure = null;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                NodeRequestAttempts++;
                LastNodeRequestTarget = targetNodeRid;
                _ = parts;
                LastNodeRequestFlags = flags;
                _ = timeout;
                LastNodeRequestMetadata = metadata;
                var received = NodeRequestHandler is { } handler
                    ? await handler(parts, timeout).ConfigureAwait(false)
                    : throw NodeRequestFailure
                        ?? new NotSupportedException(
                            "No node request result was configured for this test."
                        );
                reply = decodeReply(received);
            }
            catch (Exception error)
            {
                failure = error;
            }
            failure = receive(failure);
            if (failure is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
            return reply;
        }

        public bool SendActorBoundSession(ZLinkBackendActorRef actor, IReadOnlyList<Message> parts)
        {
            BoundSessionSendAttempts++;
            if (BoundSessionSendAccepted)
                BoundSessionReplies.Add((actor, CopyParts(parts)));
            return BoundSessionSendAccepted;
        }

        public async ValueTask SendActorBoundSessionAsync(
            ZLinkBackendActorRef actor,
            ulong expectedBindingGeneration,
            IReadOnlyList<Message> parts,
            CancellationToken cancellationToken
        )
        {
            BoundSessionSendAttempts++;
            LastBoundSessionBindingGeneration = expectedBindingGeneration;
            if (BoundSessionSendBeforeResult is { } beforeResult)
                await beforeResult().ConfigureAwait(false);
            if (BoundSessionSubmitFailure is { } failure)
                throw new ZlinkSubmitException(failure);
            if (!BoundSessionSendAccepted)
            {
                var admission = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                BoundSessionAdmission = admission;
                await admission.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            BoundSessionReplies.Add((actor, CopyParts(parts)));
        }

        public SubmitResult SendToActor(
            ZLinkBackendActorRef actor,
            IReadOnlyList<Message> parts,
            SendFlags flags
        )
        {
            LastActorSendFlags = flags;
            ActorSends.Add((actor, CopyParts(parts)));
            return ActorSendResult
                ?? (ActorSendAccepted ? SubmitResult.Ok : SubmitResult.Backpressured);
        }

        public async ValueTask SendToActorAsync(
            ZLinkBackendActorRef actor,
            IReadOnlyList<Message> parts,
            SendFlags flags,
            CancellationToken cancellationToken
        )
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (BeforeActorSendAsync is not null)
                    await BeforeActorSendAsync().WaitAsync(cancellationToken);
                var result = SendToActor(actor, parts, flags);
                if (result != SubmitResult.Ok)
                    throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }

        public IZLinkBackendSpotNode? ActorRequestNode { get; set; }

        public async ValueTask<TReply> RequestToActorAsync<TReply>(
            ZLinkBackendActorRef actor,
            IReadOnlyList<Message> parts,
            TimeSpan? timeout,
            CancellationToken cancellationToken,
            Func<IReadOnlyList<Message>, TReply> decodeReply,
            Func<Exception, Exception> mapFailure,
            Zlink.Framework.Runtime.Messaging.ZLinkRequestAdmission? requestAdmission = null,
            Action<Exception>? physicalFailure = null,
            ZLinkManagedMeshNode.PendingOperation<TReply>? operation = null,
            ZLinkManagedMeshNode? operationOwner = null
        )
        {
            if (ActorRequestNode is not null)
                return await ActorRequestNode.RequestToActorAsync(
                    actor,
                    parts,
                    timeout,
                    cancellationToken,
                    decodeReply,
                    mapFailure,
                    requestAdmission,
                    physicalFailure,
                    operation,
                    operationOwner
                );
            LastActorRequestTimeout = timeout;
            IReadOnlyList<Message> reply;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                ActorRequests.Add((actor, CopyParts(parts)));
                if (LateActorReplyFactory is not null)
                {
                    var lateReply = new[] { LateActorReplyFactory() };
                    LateActorRequestDelivery = () =>
                    {
                        try
                        {
                            _ = decodeReply(lateReply);
                        }
                        catch (Exception failure)
                        {
                            physicalFailure?.Invoke(failure);
                        }
                        finally
                        {
                            ZLinkMessageParts.DisposeAll(lateReply);
                        }
                    };
                    throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.TimedOut);
                }
                else if (ActorRequestSubmissionHandler is not null)
                    reply = await ActorRequestSubmissionHandler(
                        requestAdmission,
                        cancellationToken,
                        parts
                    );
                else
                {
                    requestAdmission?.Complete();
                    reply = ActorRequestHandler?.Invoke(parts) ?? throw new NotSupportedException();
                }
            }
            catch (Exception failure)
            {
                physicalFailure?.Invoke(failure);
                if (operation is not null)
                {
                    (operationOwner ?? RequestOperations).FailNativeDeadline(
                        operation,
                        mapFailure(failure)
                    );
                    return default!;
                }
                throw mapFailure(failure);
            }
            try
            {
                TReply decoded;
                // The real node also closes the reply before it ends the request.
                try
                {
                    decoded = decodeReply(reply);
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reply);
                }
                if (operation is not null)
                    (operationOwner ?? RequestOperations).CompleteManagedOperation(
                        operation,
                        decoded
                    );
                return decoded;
            }
            catch (Exception failure)
            {
                physicalFailure?.Invoke(failure);
                if (operation is not null)
                {
                    (operationOwner ?? RequestOperations).FailNativeDeadline(
                        operation,
                        mapFailure(failure)
                    );
                    return default!;
                }
                throw mapFailure(failure);
            }
        }

        public bool ReplyActorNoBind(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            ulong requestId,
            uint flags,
            IReadOnlyList<Message> parts
        )
        {
            BeforeNoBindReply?.Invoke(actor);
            if (!NoBindReplyAccepted)
                return false;

            NoBindReplies.Add(
                new CapturedActorReply(
                    actor,
                    sourceNodeRid,
                    sourceSessionRid,
                    requestId,
                    flags,
                    CopyParts(parts)
                )
            );
            return true;
        }

        public bool ForwardActorBoundSessionPart(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Message message,
            bool hasMore
        )
        {
            LastMessageFollowActor = actor;
            BeforeForwardActorBoundSessionPart?.Invoke();
            var result = !ForwardResults.TryDequeue(out var configured) || configured;
            lock (MessageFollowParts)
                MessageFollowParts.Add((hasMore, message.AsReadOnlySpan().ToArray()));
            if (!hasMore)
                FinalPartAttempted.TrySetResult();
            return result;
        }

        public void CloseActorBoundSession(
            ZLinkBackendActorRef actor,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) { }

        private static IReadOnlyList<byte[]> CopyParts(IReadOnlyList<Message> parts)
        {
            return parts.Select(static part => part.AsReadOnlySpan().ToArray()).ToArray();
        }
    }

    private sealed class CapturingBackendAdapterFactory(CapturingSpotNode node)
        : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            new CapturingBackendRuntimeContext(node);

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            throw new NotSupportedException();
    }

    private sealed class CapturingBackendRuntimeContext(CapturingSpotNode node)
        : IZLinkBackendRuntimeContext
    {
        public void ConfigureCoreHwm(
            AutoHwmProfile profile,
            ulong memoryLimitBytes,
            ulong budgetBytes
        ) { }

        public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot() => EmptyCoreHwmBudget.Snapshot;

        public void ResetCoreHwmBudgetMetrics() => throw new NotSupportedException();

        public void ConfigureApplicationJobQueue(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobQueue applicationJobQueue
        ) { }

        public IDealerSocket CreateDealerSocket() => throw new NotSupportedException();

        public IRouterSocket CreateRouterSocket() => throw new NotSupportedException();

        public void Shutdown() { }

        public IPubSocket CreatePublisherSocket() => throw new NotSupportedException();

        public ISubSocket CreateSubscriberSocket() => throw new NotSupportedException();

        public IZLinkBackendSpotNode CreateSpotNode(string meshName) => node;

        public IZLinkBackendStreamSocket CreateStreamSocket(
            string standaloneMeshName,
            IZLinkBackendSpotNode? actorDispatchNode = null
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref node.RuntimeContextDisposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CapturingMessageFlowObserver : IDisposable
    {
        private readonly ActivityListener _listener;
        private readonly ConcurrentQueue<ObservedMessageFlow> _events = new();
        private readonly Action<ObservedMessageFlow>? _onObserved;

        public CapturingMessageFlowObserver(Action<ObservedMessageFlow>? onObserved = null)
        {
            _onObserved = onObserved;
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                    ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = Capture,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public IReadOnlyCollection<ObservedMessageFlow> Events
        {
            get
            {
                global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
                return _events.ToArray();
            }
        }

        public async Task<ObservedMessageFlow> WaitAsync(TimeSpan timeout)
        {
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
            {
                var observed = Events.FirstOrDefault(flow => flow.Phase == "sent");
                if (observed is not null)
                    return observed;
                await Task.Delay(5);
            }

            throw new TimeoutException("Timed out waiting for message-flow phase 'sent'.");
        }

        public async Task<ObservedMessageFlow> WaitAsync(string outcome, TimeSpan timeout)
        {
            var deadlineStarted = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(deadlineStarted) < timeout)
            {
                var observed = Events.FirstOrDefault(flow => flow.Outcome == outcome);
                if (observed is not null)
                    return observed;
                await Task.Delay(5);
            }

            throw new TimeoutException($"Timed out waiting for message-flow outcome '{outcome}'.");
        }

        public void Dispose() => _listener.Dispose();

        private void Capture(Activity activity)
        {
            string? Tag(string name) =>
                activity.TagObjects.FirstOrDefault(tag => tag.Key == name).Value?.ToString();
            var phase = Normalize(Tag("phase") ?? activity.Events.FirstOrDefault().Name);
            var flow = new ObservedMessageFlow(
                phase,
                Tag("outcome") ?? (Tag("event_id") == "zlink.dispatch_error" ? "failed" : phase),
                Normalize(Tag("surface") ?? Tag("zlink.surface")),
                Normalize(Tag("message_kind") ?? Tag("zlink.kind")),
                Tag("packet_name") ?? Tag("zlink.packet.name"),
                Tag("channel_name") ?? Tag("zlink.channel.name"),
                Tag("correlation_id"),
                Tag("flow_id"),
                Tag("flow_origin"),
                Tag("actor_id") ?? Tag("zlink.actor.id"),
                Tag("source_rid") ?? Tag("zlink.source.rid"),
                Tag("target_rid") ?? Tag("zlink.peer.rid"),
                Tag("spot_id") ?? Tag("zlink.spot.id"),
                Normalize(Tag("reason") ?? Tag("zlink.reason")),
                Normalize(Tag("action") ?? Tag("zlink.action")),
                Tag("stream_session_id"),
                Tag("error_type"),
                Tag("error_message"),
                Tag("mesh_name"),
                Tag("detail")
            );
            _events.Enqueue(flow);
            _onObserved?.Invoke(flow);
        }

        private static string? Normalize(string? value) =>
            value switch
            {
                "SpotActor" => "actor",
                "StreamSession" => "stream",
                "ActorSend" => "send",
                "ActorRequest" => "request",
                "HandlerMissing" => "no_handler",
                "PayloadDecodeFailed" => "decode_error",
                "HandlerException" => "handler_exception",
                "InvalidFrame" => "invalid_frame",
                "ReplyPathMissing" => "reply_path_missing",
                "ReplyError" => "reply_error",
                "FailCaller" => "fail_caller",
                _ => value?.Replace('-', '_').ToLowerInvariant(),
            };
    }

    private sealed record ObservedMessageFlow(
        string? Phase,
        string? Outcome,
        string? Surface,
        string? MessageKind,
        string? PacketName,
        string? ChannelName,
        string? CorrelationId,
        string? FlowId,
        string? FlowOrigin,
        string? ActorId,
        string? SourceRid,
        string? TargetRid,
        string? SpotId,
        string? Reason,
        string? Action,
        string? StreamSessionId,
        string? ErrorType,
        string? ErrorMessage,
        string? MeshName,
        string? Detail
    );

    private sealed class ThrowingBackendAdapterFactory : IZLinkBackendAdapterFactory
    {
        public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
            throw new NotSupportedException();

        public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter() =>
            throw new NotSupportedException();
    }

    private sealed class ThrowingRuntimeErrorSink : IZLinkRuntimeFailureReporter
    {
        public void ReportHandlerException(Exception exception)
        {
            throw new InvalidOperationException("Runtime handler failed.", exception);
        }

        public void ReportUnhandledCallbackException(Exception exception)
        {
            throw new InvalidOperationException("Runtime callback failed.", exception);
        }

        public void ReportRuntimeTaskException(string name, Exception exception)
        {
            throw new InvalidOperationException($"Runtime task '{name}' failed.", exception);
        }
    }
}
