using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;
using Systems.Zlink.Stream.Connector.Runtime.Transport;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class HostRelocationSealStageTests
{
    [Fact]
    public async Task RouteMeshPeerReportsDrainingAfterRelocation()
    {
        var trace = new RelocationBehaviorTrace();
        var store = new ZLinkInMemoryLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            false
        );
        var rid = source.LocalNodeRid;
        var result = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                }
            );
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            false
        );
        var mesh = target.Services.GetRequiredService<IZLinkRouteMeshRuntime>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await foreach (
            var update in mesh.ObserveAsync(RelocationBehaviorHost.MeshName, timeout.Token)
        )
        {
            var status = update.Status;
            if (
                !status.Peers.Any(peer =>
                    peer.NodeRid == rid && peer.State == ZLinkPeerState.Draining
                )
            )
                continue;
            Assert.Equal(
                ZLinkTopologyReason.Draining,
                Assert.Single(status.Peers).UnavailableReason
            );
            Assert.Equal(ZLinkTopologyState.Ready, status.State);
            Assert.True(status.IsReady);
            Assert.Equal(0, status.ReadyPeerCount);
            return;
        }
        Assert.Fail("The relocated source was not observed as draining.");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Relocated_timer_handler_mismatch_obeys_callback_commit_boundary(
        bool configure,
        bool catchMismatch
    )
    {
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener(path + ".mismatch")
            : null;
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var initialization = 0;
        ZLinkSpotActivation? failedTargetActivation = null;
        var targetFailure = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        async ValueTask RegisterAsync(
            IZLinkSpotContext context,
            CancellationToken cancellationToken
        )
        {
            if (Interlocked.Increment(ref initialization) == 1)
                await context.AddTimer<SourceTimerHandler>(
                    "pulse",
                    TimeSpan.FromHours(1),
                    cancellationToken: cancellationToken
                );
            else
            {
                if (!configure)
                    failedTargetActivation = (ZLinkSpotActivation)
                        ZLinkSpotAmbientContext.RequireCurrent();
                IZLinkTimer? restored = catchMismatch
                    ? await context.AddTimer<SourceTimerHandler>(
                        "pulse",
                        TimeSpan.FromHours(2),
                        cancellationToken: cancellationToken
                    )
                    : null;
                var snapshot = restored is Zlink.Framework.Runtime.Timers.ZLinkTimer timer
                    ? timer.Snapshot()
                    : null;
                try
                {
                    await context.AddTimer<TargetTimerHandler>(
                        "pulse",
                        TimeSpan.FromHours(1),
                        cancellationToken: cancellationToken
                    );
                    targetFailure.TrySetResult(null);
                }
                catch (Exception exception)
                {
                    if (!catchMismatch)
                    {
                        targetFailure.TrySetResult(exception);
                        throw;
                    }
                    var reattached = await context.AddTimer<SourceTimerHandler>(
                        "pulse",
                        TimeSpan.FromHours(3),
                        cancellationToken: cancellationToken
                    );
                    Assert.Same(restored, reattached);
                    Assert.Equal(
                        snapshot,
                        Assert
                            .IsType<Zlink.Framework.Runtime.Timers.ZLinkTimer>(reattached)
                            .Snapshot()
                    );
                    Assert.Equal(TimeSpan.FromHours(1), snapshot!.Period);
                    targetFailure.TrySetResult(exception);
                }
            }
        }
        if (configure)
            trace.ConfigureTarget = context =>
                RegisterAsync(context, CancellationToken.None).GetAwaiter().GetResult();
        else
            trace.InitializeTarget = RegisterAsync;
        var store = new ZLinkInMemoryLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            true,
            relocateSpots: true
        );
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("mismatched-timer", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            true,
            relocateSpots: true
        );
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await Task.WhenAll(
            WaitForReadyPeersAsync(source.Services, 1, ready.Token),
            WaitForReadyPeersAsync(target.Services, 1, ready.Token)
        );
        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                }
            )
            .AsTask();
        var failure = Assert.IsType<ZLinkFrameworkException>(
            await targetFailure.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
        var result = await relocation;
        if (configure && !catchMismatch)
        {
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Serving,
                source.Services.GetRequiredService<IZLinkFrameworkRuntime>().Status.State
            );
        }
        else
        {
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        }
        if (!configure && !catchMismatch)
        {
            await target.DisposeAsync();
            Assert.NotNull(failedTargetActivation);
            Assert.True(failedTargetActivation.IsDisposed);
        }
    }

    private sealed class SourceTimerHandler : IZLinkSpotTimerHandler<BehaviorTargetSpot>
    {
        public ValueTask HandleAsync(
            BehaviorTargetSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class TargetTimerHandler : IZLinkSpotTimerHandler<BehaviorTargetSpot>
    {
        public ValueTask HandleAsync(
            BehaviorTargetSpot spot,
            ZLinkTimerTick tick,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    [Fact]
    public void Canonical_binding_handle_survives_capture_without_private_token_bytes()
    {
        var owner = RoutingId.From(new byte[] { 0, 255, 128 });
        var session = RoutingId.From(new byte[] { 0, 254 });
        var token = ZLinkActorBoundSessionBindingToken.Canonical(
            owner,
            long.MaxValue,
            "owner",
            4,
            session,
            5
        );
        var source = new ZLinkRemoteActorBoundSessionRoute(
            owner,
            session,
            token,
            5,
            6,
            7,
            "mesh",
            8,
            9,
            long.MaxValue,
            0,
            "owner",
            4
        );
        var binding = ZLinkSessionRelocationWire.CaptureBinding(source)!;
        binding.ParticipantId = 3;
        var participant = new ZLinkRelocationParticipantEnvelope(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor"),
            ZLinkPlacementObjectKind.Actor,
            6,
            7,
            default,
            [],
            []
        )
        {
            SessionBinding = binding,
        };
        var restored = ZLinkSessionRelocationWire.RestoreBinding(participant, "mesh", 8, 9);
        Assert.Equal(token, restored.BindingToken);
        Assert.Equal(source.NodeRid, restored.NodeRid);
        Assert.Equal(source.SessionRid, restored.SessionRid);
        Assert.Equal(source.SessionOwnerNodeGeneration, restored.SessionOwnerNodeGeneration);
        Assert.NotEqual(
            token,
            ZLinkActorBoundSessionBindingToken.Canonical(
                owner,
                long.MaxValue,
                "owner",
                4,
                session,
                6
            )
        );
        var maximumGenerationToken = ZLinkActorBoundSessionBindingToken.Canonical(
            owner,
            ulong.MaxValue,
            "owner",
            4,
            session,
            5
        );
        Assert.Equal(
            maximumGenerationToken,
            ZLinkActorBoundSessionBindingToken.Canonical(
                owner,
                ulong.MaxValue,
                "owner",
                4,
                session,
                5
            )
        );
    }

    [Fact]
    public void V2_session_binding_validator_rejects_zero_owner_node_generation()
    {
        var binding = new Zlink.Framework.Runtime.Protocol.ServiceWireV1.RelocationSessionBinding
        {
            ParticipantId = 1,
            SessionOwnerNodeRid = Google.Protobuf.ByteString.CopyFrom([1]),
            SessionOwnerNodeGeneration = 0,
            SessionOwnerId = "owner",
            SessionOwnerLeaseGeneration = 1,
            SessionRid = Google.Protobuf.ByteString.CopyFrom([2]),
            BindingGeneration = 1,
        };

        var error = Zlink.Framework.Runtime.Protocol.ServiceWire.ServiceWireValidator.Validate(
            binding
        );

        Assert.Equal("nonzero-u64", error?.Rule);
        Assert.Equal("sessionOwnerNodeGeneration", error?.Field);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    public async Task Three_nodes_relocate_bound_actor_during_handler_and_stop_cleanly(
        bool bindBeforeJoin,
        bool reuseTerminalMailbox,
        bool relocateAgain
    )
    {
        using var debug = new SealStageDebugCapture();
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener(path)
            : null;
        var trace = new RelocationBehaviorTrace
        {
            CaptureNodes = relocateAgain ? ["source", "target"] : ["source"],
            RestoreNodes = relocateAgain ? ["target", "successor"] : ["target"],
        };
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            true,
            relocateSpots: true
        );
        var spots = source.Services.GetRequiredService<IZLinkSpotManager>();
        for (var i = 1; i <= 3; i++)
            _ = await spots
                .GetOrCreate($"zone-{i}", RelocationBehaviorHost.SpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Async();
        var actorId = $"seal-stage-{Guid.NewGuid():N}";
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        if (!bindBeforeJoin)
        {
            _ = await source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin("zone-2"))
                .Async<BehaviorAck>();
            await trace.WaitAsync("publicJoinCompleted");
        }
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            true,
            relocateSpots: true
        );
        if (reuseTerminalMailbox)
        {
            var previous = target.Runtime.GetOrCreateActorState(actorId);
            var retired = previous.BeginHandlerActivationCompletion(
                previous.ClearAfterDestroyOnLane
            );
            _ = await retired.Completion;
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                previous.ReserveHandoffRestoreBarrier()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        }
        var builder = Host.CreateApplicationBuilder();
        var handler = new SealStageHandler();
        var sessionTime = new ControllableTimeProvider();
        builder.Services.AddSingleton(handler);
        builder.Services.AddZLinkFramework(options =>
        {
            // This scenario exercises continuity before seal expiry. Wall-clock
            // contention must not advance the Session owner's seal deadline.
            options.UseTestTimeProvider(sessionTime);
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .ConfigureDispatch()
                .Diagnostics.SetLevel(
                    flow is null ? ZLinkDiagnosticsLevel.Off : ZLinkDiagnosticsLevel.Detailed
                );
            options
                .AddRouteMesh(RelocationBehaviorHost.MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix("aaa-session")
                .Objects()
                .Client();
            options
                .AddStreamNode("seal-stage-stream")
                .Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch()
                .AddSession<SealStageSession>();
        });
        using var session = builder.Build();
        await session.StartAsync();
        using (var readyDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            await Task.WhenAll(
                WaitForReadyPeersAsync(source.Services, 2, readyDeadline.Token),
                WaitForReadyPeersAsync(target.Services, 2, readyDeadline.Token),
                WaitForReadyPeersAsync(session.Services, 2, readyDeadline.Token)
            );
        sessionTime.Advance(TimeSpan.FromMilliseconds(1));
        var sessionRuntime = session.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(
                    sessionRuntime
                        .GetListenerStatus(ZLinkListenerKind.Stream, "seal-stage-stream")
                        .Endpoint!
                ),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        var connectorEvents = new ConcurrentQueue<string>();
        using var connectorDisconnectedSub = connector.OnDisconnected(
            (disconnected, _) =>
            {
                connectorEvents.Enqueue($"disconnected(closeReason={disconnected.CloseReason})");
                return ValueTask.CompletedTask;
            }
        );
        using var connectorErrorSub = connector.OnErrorReceived(
            (error, _) =>
            {
                connectorEvents.Enqueue(
                    $"error(code={error.Code}, message={error.Message}, exception={error.Exception?.GetType().Name})"
                );
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();
        await connector.Send(new SealStageBind(actorId)).Async();
        await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (bindBeforeJoin)
        {
            await connector.Request(new BeginBehaviorJoin("zone-2")).Async<BehaviorAck>();
            await trace.WaitAsync("publicJoinCompleted");
        }
        var before = await connector
            .Request(new SealStageSessionInfoRequest())
            .Async<SealStageSessionInfo>();
        var pushed = connector.WaitFor<BehaviorAck>().Timeout(TimeSpan.FromSeconds(5)).Async();
        await connector.Send(new SealStageWork("relocation-overlap")).Async();
        await trace.WaitAsync("overlapHandlerStarted");
        var relocation = source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(10),
                }
            )
            .AsTask();
        try
        {
            // The overlap handler holds its turn until relocation has started,
            // so relocation must wait for that accepted turn to complete.
            using (var relocatingDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                await WaitForStateAsync(
                    source.Services,
                    ZLinkFrameworkRuntimeState.Relocating,
                    relocatingDeadline.Token
                );
            trace.ReleaseSealStageWork.TrySetResult();
            _ = await pushed;
            var relocationResult = await relocation.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(
                (ZLinkFrameworkRelocationOutcome.Relocated, ZLinkFrameworkRelocationReason.None),
                (relocationResult.Outcome, relocationResult.Reason)
            );
            Assert.Equal(1, trace.TargetLifecycleAttemptCount);
            sessionTime.Advance(TimeSpan.FromMilliseconds(1));
            if (flow is not null)
            {
                await WaitUntilAsync(() =>
                    ZLinkMessageFlowDelivery.Shared.State is { Pending: 0, Executing: false }
                );
                var stages = flow.ReadLines()
                    .Select(line =>
                        System.Text.Json.JsonDocument.Parse(
                            line[(line.IndexOf(" tags=", StringComparison.Ordinal) + 6)..]
                        )
                    )
                    .ToArray();
                try
                {
                    for (var i = 1; i <= 3; i++)
                    {
                        var spotStages = stages
                            .Where(record =>
                                record.RootElement.TryGetProperty("spot_id", out var spot)
                                && spot.GetString() == $"zone-{i}"
                            )
                            .Where(record => record.RootElement.TryGetProperty("detail", out _))
                            .Select(record => record.RootElement.GetProperty("detail").GetString())
                            .ToArray();
                        foreach (
                            var transition in new[]
                            {
                                "prepare_submit",
                                "prepare_submitted",
                                "prepare_accepted",
                                "chunks_sent",
                                "chunks_assembled",
                                "target_restore_begin",
                                "target_restore_end",
                                "relay_ready_received",
                            }
                        )
                            Assert.Contains(transition, spotStages);
                    }
                }
                finally
                {
                    foreach (var stage in stages)
                        stage.Dispose();
                }
            }
            var after = await connector
                .Request(new SealStageSessionInfoRequest())
                .Async<SealStageSessionInfo>();
            Assert.Equal(before, after);
            var nextPush = connector
                .WaitFor<BehaviorAck>()
                .Timeout(TimeSpan.FromSeconds(5))
                .Async();
            await connector.Send(new SealStageWork("after-relocation")).Async();
            await trace.WaitAsync("afterRelocationPush");
            Assert.Equal("after-relocation", (await nextPush).Payload.Marker);
            Assert.False(
                handler.Disconnected.Task.IsCompleted,
                $"Session disconnected unexpectedly after first relocation. {handler.FormatDisconnectDiagnostics(connector, connectorEvents)}"
            );
            if (relocateAgain)
            {
                await source.StopAsync();
                await using var successor = await RelocationBehaviorHost.StartAsync(
                    "successor",
                    trace,
                    store,
                    true,
                    relocateSpots: true
                );
                using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await Task.WhenAll(
                    WaitForReadyPeersAsync(target.Services, 2, ready.Token),
                    WaitForReadyPeersAsync(successor.Services, 2, ready.Token),
                    WaitForReadyPeersAsync(session.Services, 2, ready.Token)
                );
                await WaitUntilAsync(() =>
                    IsRouteReady(target.Runtime, successor)
                    && IsRouteReady(
                        session.Services.GetRequiredService<ZLinkFrameworkRuntime>(),
                        successor
                    )
                );
                var second = await target
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .RelocateAsync(
                        new ZLinkFrameworkRelocationOptions
                        {
                            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            Deadline = TimeSpan.FromSeconds(10),
                        }
                    );
                Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, second.Outcome);
                sessionTime.Advance(TimeSpan.FromMilliseconds(1));
                var finalPush = connector
                    .WaitFor<BehaviorAck>()
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async();
                await connector.Send(new SealStageWork("second-move")).Async();
                await trace.WaitAsync("sealStagePushed:second-move@successor");
                Assert.Equal("second-move", (await finalPush).Payload.Marker);
                Assert.Equal(
                    before,
                    await connector
                        .Request(new SealStageSessionInfoRequest())
                        .Async<SealStageSessionInfo>()
                );
                Assert.False(
                    handler.Disconnected.Task.IsCompleted,
                    $"Session disconnected unexpectedly after second relocation. {handler.FormatDisconnectDiagnostics(connector, connectorEvents)}"
                );
                await connector.Close.Async();
                return;
            }
            await connector.Close.Async();
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (
                    await target
                        .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                        .ShutdownAsync(TimeSpan.FromSeconds(5))
                ).Outcome
            );
        }
        finally
        {
            trace.ReleaseSealStageWork.TrySetResult();
            await sessionTime.RunWithRealTimeAdvanceAsync(() => session.StopAsync());
        }
    }

    [Fact]
    public void SealStageHandler_formats_disconnect_reason_path_and_native_value()
    {
        var nativeDetails = SealStageHandler.FormatServerDisconnect(
            "sess-1",
            [
                new ZLinkStreamError(
                    ZLinkStreamSessionError.TransportError,
                    "Disconnected",
                    ZLinkDisconnectReason.TransportError
                ),
            ],
            ZlinkStreamCloseReason.TransportError,
            ZLinkMessageFlowReason.StaleTarget,
            disposeOwnsClose: false,
            terminalFailure: null,
            stackTrace: null
        );
        Assert.Contains("path=native-disconnected", nativeDetails);
        Assert.Contains("closeReason=TransportError", nativeDetails);
        Assert.Contains("nativeDisconnectReason=TransportError(4)", nativeDetails);

        var protocolDetails = SealStageHandler.FormatServerDisconnect(
            "sess-2",
            [new ZLinkStreamError(ZLinkStreamSessionError.Internal, "bad frame header")],
            ZlinkStreamCloseReason.ProtocolError,
            ZLinkMessageFlowReason.StaleTarget,
            disposeOwnsClose: false,
            terminalFailure: null,
            stackTrace: null
        );
        Assert.Contains("path=protocol-error", protocolDetails);
        Assert.Contains("closeReason=ProtocolError", protocolDetails);
        Assert.Contains("message=bad frame header", protocolDetails);

        var drainDetails = SealStageHandler.FormatServerDisconnect(
            "sess-3",
            [],
            ZlinkStreamCloseReason.ServerDrain,
            ZLinkMessageFlowReason.Shutdown,
            disposeOwnsClose: false,
            terminalFailure: null,
            stackTrace: null
        );
        Assert.Contains("path=shutdown-or-drain", drainDetails);
        Assert.Contains("closeReason=ServerDrain", drainDetails);
    }

    // Relocation 04 §4.2, §4.4, §4.6, §7 and §10 (#1877): a member frame that
    // the source holds after the SpotWide seal reaches the target and runs
    // there after the target commit. Held before the payload is captured, it
    // is carried as backlog; held after the payload, it follows through the
    // Message Follow route from the relocating (Draining but still admitted)
    // source. Either way the handler pushes through the bound Session with the
    // committed target binding.
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task Held_member_work_replayed_on_target_pushes_through_bound_session(
        bool heldAfterPayload,
        bool holdTargetCommitResponse
    ) =>
        RunHeldMemberWorkReplayAsync(
            heldAfterPayload,
            holdTargetCommitResponse,
            blockSourceClosingUntilDeadline: false
        );

    // Host relocation 05 §13 (#6029): once the target's aggregate commit is
    // confirmed and the source dispatch is detached, a later source cleanup
    // step that exhausts the relocation deadline (here the source Closing
    // callback) does not change the confirmed unit result.
    [Fact]
    public Task Confirmed_target_commit_is_relocated_when_source_closing_exhausts_deadline() =>
        RunHeldMemberWorkReplayAsync(
            heldAfterPayload: true,
            holdTargetCommitResponse: true,
            blockSourceClosingUntilDeadline: true
        );

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Previous_owner_actor_work_sent_before_commit_runs_once_on_target(bool staged)
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseSealStageWork.TrySetResult();
        CommitResponseGateStore? commitStore = null;
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var gate = Assert.IsType<CommitResponseGateStore>(commitStore);
                var queue = context.Target.Runtime.ApplicationJobQueue!;
                var services = context.Target.Services;
                var target = services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
                long bytes = 0;
                var sender = context.Source.Runtime;
                Task<BehaviorAck> reply;

                IReadOnlyList<Message> Packet<T>(T value, ZlinkStreamMessageKind kind)
                {
                    var encoded = ZLinkStreamPacketPayloadCodec.Encode(
                        value,
                        typeof(T),
                        sender.Registration.Codecs
                    );
                    var request = kind == ZlinkStreamMessageKind.Request;
                    var flags = request
                        ? ZlinkStreamHeaderFlags.HasRequestSeq
                        : ZlinkStreamHeaderFlags.None;
                    var header = new ZlinkStreamHeader(
                        kind,
                        encoded.Codec,
                        flags,
                        request ? new ZlinkStreamRequestSeq(1) : null,
                        typeof(T).Name,
                        ZlinkStreamMetadata.Empty,
                        ZlinkStreamCorrelation.Next()
                    );
                    return
                    [
                        Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
                        Message.From(encoded.Payload.Span),
                    ];
                }

                var relocation = context.StartRelocation();
                try
                {
                    await gate.BeforeCommit.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    var stage = Assert.Single(target.ActiveStages);
                    var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(context.ActorId);
                    var participants = stage.Envelope.Participants;
                    var participant = participants.Single(p => p.AuthorityKey == key);
                    var prior = participant.AuthorityOwnerGeneration;
                    var actor = new ActorRef(
                        context.ActorId,
                        participant.ObjectGeneration,
                        stage.TargetMeshName,
                        context.Target.LocalNodeRid
                    );
                    bytes = checked((long)queue.JobMemoryLimitBytes);
                    queue.AddReplyMemory(bytes);
                    // The source has sealed application calls. Submit the in-flight packets
                    // through the source mesh so the target verifies its actual sender fence.
                    var mesh = sender.GetMeshNodeRuntime(stage.TargetMeshName);
                    var destination = actor.ToBackend();
                    mesh.ObserveActorAuthority(
                        destination,
                        stage.TargetNodeLifecycleGeneration,
                        prior,
                        stage.TargetOwnerLeaseGeneration
                    );
                    await mesh.Node.SendToActorAsync(
                        destination,
                        Packet(new SealStageWork("previous-owner"), ZlinkStreamMessageKind.Send),
                        SendFlags.None,
                        CancellationToken.None
                    );
                    await WaitUntilAsync(() => queue.GetStatus().CapacityWaiters > 0);
                    var parts = Packet(new BehaviorWork("direct"), ZlinkStreamMessageKind.Request);
                    var request = ZLinkRequestAdmission.Run<BehaviorAck>(admission =>
                        mesh.Node.RequestToActorAsync(
                            destination,
                            parts,
                            TimeSpan.FromSeconds(10),
                            CancellationToken.None,
                            frames =>
                                ZLinkActorReplyDecoder.Decode<BehaviorAck>(
                                    frames,
                                    sender.Flow.CaptureEnabled,
                                    sender.Registration.Codecs
                                ),
                            static error => error,
                            admission
                        )
                    );
                    try
                    {
                        await request.Admitted;
                    }
                    finally
                    {
                        ZLinkMessageParts.DisposeAll(parts);
                    }
                    reply = request.AsTask();
                    Assert.True(queue.GetStatus().CapacityWaiters > 0);
                    AssertHeld();

                    // Copy before a committed Store read fixes the inventory deadline.
                    var expired = stage with
                    {
                        FollowDuration = TimeSpan.Zero,
                    };
                    gate.AllowCommit.TrySetResult();
                    var committed = await gate.Committed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(prior < committed.AuthorityOwnerGeneration);
                    AssertHeld();
                    if (staged)
                    {
                        Assert.True(
                            context.Target.Runtime.TryGetActorState(context.ActorId, out var state)
                        );
                        queue.ReleaseReplyMemory(bytes);
                        bytes = 0;
                        await WaitForAdmissionsAsync(state.Handoff);
                        AssertHeld();
                    }

                    void AssertHeld()
                    {
                        Assert.False(reply.IsCompleted);
                        Assert.Empty(trace.DeliveredMarkers);
                        Assert.DoesNotContain("overlapHandlerStarted", trace.Events);
                    }

                    var source = stage.SourceNodeRid;
                    var generation = stage.SourceNodeLifecycleGeneration;
                    var other = context.Target.LocalNodeRid;
                    Assert.False(await AdmitAsync(other, generation, prior));
                    Assert.False(await AdmitAsync(source, generation ^ (1UL << 63), prior));
                    Assert.False(await AdmitAsync(source, generation, prior - 1));
                    var current = committed.AuthorityOwnerGeneration;
                    Assert.False(await AdmitAsync(source, generation, current + 1));
                    Assert.Null(
                        await target.ReadAdmissionOriginAsync(
                            expired,
                            key,
                            prior,
                            source,
                            generation,
                            CancellationToken.None
                        )
                    );
                    var confirmed = Assert.IsType<ZLinkRelocationOrigin>(
                        await target.ReadAdmissionOriginAsync(
                            stage,
                            key,
                            prior,
                            source,
                            generation,
                            CancellationToken.None
                        )
                    );
                    Assert.True(await AdmitAsync(source, generation, current));

                    // Expire Follow after the Store check and before the operation is claimed.
                    ZLinkRelocationOrigin? prepared = confirmed with
                    {
                        CommittedOwner = prior,
                        FollowUntil = TimeSpan.Zero,
                    };
                    var observed = new ObservedAuthority(
                        stage.TargetNodeLifecycleGeneration,
                        prior,
                        stage.TargetOwnerLeaseGeneration,
                        source,
                        generation,
                        new MeshOperationId(45, 103)
                    );
                    Assert.Equal(
                        DeliveryDecision.Rejected,
                        ZLinkRelocationOrigin.Decide(
                            ref prepared,
                            observed,
                            prior,
                            generation: 1,
                            confirmed: confirmed with
                            {
                                FollowUntil = TimeSpan.Zero,
                            }
                        )
                    );
                    Assert.Equal(
                        DeliveryDecision.Accepted,
                        ZLinkRelocationOrigin.Decide(
                            ref prepared,
                            observed,
                            prior,
                            generation: 1,
                            confirmed: confirmed
                        )
                    );

                    async Task<bool> AdmitAsync(RoutingId rid, ulong lifecycle, ulong owner) =>
                        await target.ReadAdmissionOriginAsync(
                            stage,
                            key,
                            owner,
                            rid,
                            lifecycle,
                            CancellationToken.None
                        )
                            is not null;

                    gate.Release.TrySetResult();
                    var result = await relocation.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
                    if (!staged)
                        await WaitUntilAsync(() => target.ActiveStages.Count == 0);
                }
                finally
                {
                    gate.AllowCommit.TrySetResult();
                    gate.Release.TrySetResult();
                    if (bytes != 0)
                        queue.ReleaseReplyMemory(bytes);
                }

                Assert.Equal("direct", (await reply).Marker);
                const string pushed = "sealStagePushed:previous-owner@target";
                await trace.WaitAsync(pushed);
                Assert.Single(trace.Events, item => item == pushed);
                Assert.Equal(["direct"], trace.DeliveredMarkers);
            },
            (inner, actorId, sourceRid) =>
                commitStore = new CommitResponseGateStore(
                    inner,
                    actorId,
                    snapshot => snapshot.Allocation.Descriptor.Rid != sourceRid,
                    holdBeforeCommit: true
                )
        );
    }

    private static async Task WaitForAdmissionsAsync(ZLinkActorHandoffState handoff)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Task<bool>[] checks;
        do
        {
            checks = await handoff._lane.RunAsync(() =>
            {
                var frames = handoff._frames;
                return frames.Select(frame => frame.TargetAdmission).OfType<Task<bool>>().ToArray();
            });
            if (checks.Length < 2)
                await Task.Delay(TimeSpan.FromMilliseconds(5), deadline.Token);
        } while (checks.Length < 2);
        Assert.Equal(2, checks.Length);
        var accepted = await Task.WhenAll(checks).WaitAsync(deadline.Token);
        Assert.All(accepted, result => Assert.True(result));
    }

    // Location runtime 01 §9.2: after target CAS commits and before target
    // finishes local publication/Ready, both remote direct (hop 0) ActorSend
    // and local ActorSend on the target enter the temporary queue and replay
    // on the target without rejection.
    [Fact]
    public async Task Commit_window_direct_and_local_actor_sends_replay_on_target()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseSealStageWork.TrySetResult();
        CommitResponseGateStore? commitStore = null;
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var relocation = context.StartRelocation();
                try
                {
                    await commitStore!.Committed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    await context
                        .SessionServices.GetRequiredService<ZLinkStoreLocationResolvers>()
                        .InvalidateActorRouteAsync(new(context.ActorId));
                    await context.SendFromSessionNodeAsync("direct-early-send");
                    await context
                        .Target.Services.GetRequiredService<IZLinkActorClient>()
                        .SendToActor(context.ActorId, new SealStageWork("local-early-send"))
                        .Async();
                    Assert.DoesNotContain("overlapHandlerStarted", trace.Events);
                }
                finally
                {
                    commitStore?.Release.TrySetResult();
                }

                var result = await relocation.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
                Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
                await trace.WaitAsync("sealStagePushed:direct-early-send@target");
                await trace.WaitAsync("sealStagePushed:local-early-send@target");
            },
            (inner, actorId, sourceRid) =>
                commitStore = new CommitResponseGateStore(
                    inner,
                    actorId,
                    snapshot => snapshot.Allocation.Descriptor.Rid != sourceRid
                )
        );
    }

    private static async Task RunHeldMemberWorkReplayAsync(
        bool heldAfterPayload,
        bool holdTargetCommitResponse,
        bool blockSourceClosingUntilDeadline
    )
    {
        var trace = new RelocationBehaviorTrace();
        if (blockSourceClosingUntilDeadline)
            trace.OnSpotClosing = async (closing, cancellationToken) =>
            {
                if (closing.Reason == ZLinkSpotCloseReason.RelocationOut)
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            };
        trace.ReleaseSealStageWork.TrySetResult();
        var holdGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        CommitResponseGateStore? commitStore = null;
        if (heldAfterPayload)
            trace.TargetActorRestoreGate = holdGate.Task;
        else
            trace.SourceActorCaptureGate = holdGate.Task;
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var relocation = context.StartRelocation();
                // The source capture (or the target restore) waits after the
                // SpotWide seal, so the source holds member ingress. The
                // Session owner already holds Session→Actor messages for this
                // binding and the relocating source admits no new local
                // operation, so the held frame comes from another node's Actor
                // client.
                await trace.WaitAsync(
                    heldAfterPayload ? "targetStateRestoring" : "sourceStateCapturing"
                );
                await context.SendFromSessionNodeAsync("held-work");
                await context
                    .Backlog.WaitForBacklogAsync(context.ActorId)
                    .WaitAsync(TimeSpan.FromSeconds(10));
                holdGate.TrySetResult();
                try
                {
                    if (commitStore is not null)
                        await commitStore.Committed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    var result = await relocation.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
                    Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
                    if (commitStore is not null)
                        Assert.DoesNotContain("overlapHandlerStarted", trace.Events);
                }
                finally
                {
                    commitStore?.Release.TrySetResult();
                }
                await trace.WaitAsync("sealStagePushed:held-work@target");
            },
            holdTargetCommitResponse
                ? (inner, actorId, sourceRid) =>
                    commitStore = new CommitResponseGateStore(
                        inner,
                        actorId,
                        snapshot => snapshot.Allocation.Descriptor.Rid != sourceRid
                    )
                : null
        );
    }

    // Relocation 04 §4.1 (#1877): the Session owner seals a member Actor's
    // binding before the source stops that member's application dispatch.
    // While a member turn holds the SpotWide source, the source already
    // captures member ingress; by then a Session→Actor message is held by the
    // Session owner and reaches the Actor on the target. It never enters the
    // source handoff backlog through the bound route.
    [Fact]
    public async Task Member_session_binding_is_sealed_before_source_dispatch_stops()
    {
        var trace = new RelocationBehaviorTrace();
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                await context.SendFromSessionNodeAsync("hold-turn");
                await trace.WaitAsync("overlapHandlerStarted");
                var relocation = context.StartRelocation();
                var sourceState = context.Source.Runtime.GetOrCreateActorState(context.ActorId);
                await WaitUntilAsync(() => sourceState.Handoff.CapturesSourceIngress);
                await context.Connector.Send(new SealStageWork("via-session")).Async();
                trace.ReleaseSealStageWork.TrySetResult();
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await relocation.WaitAsync(TimeSpan.FromSeconds(15))).Outcome
                );
                await trace.WaitAsync("sealStagePushed:via-session@target");
                Assert.DoesNotContain(
                    context.Backlog.Lines,
                    line =>
                        line.StartsWith(
                            $"capture_entry actor={context.ActorId} ",
                            StringComparison.Ordinal
                        ) && line.Contains(" bound_route=True ", StringComparison.Ordinal)
                );
            }
        );
    }

    [Fact]
    public async Task SpotWide_last_source_turn_push_precedes_target_first_push()
    {
        var trace = new RelocationBehaviorTrace();
        var received = new ConcurrentQueue<string>();
        var sourcePush = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetPush = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                Assert.True(
                    context.Source.Runtime.TryGetActorBoundSession(context.ActorId, out var route)
                );
                using var subscription = context.Connector.On<BehaviorAck>(
                    (notice, _) =>
                    {
                        received.Enqueue(notice.Payload.Marker);
                        if (notice.Payload.Marker == "source-last")
                            sourcePush.TrySetResult();
                        if (notice.Payload.Marker == "target-first")
                            targetPush.TrySetResult();
                        return ValueTask.CompletedTask;
                    }
                );
                var sourceState = context.Source.Runtime.GetOrCreateActorState(context.ActorId);
                await context.Connector.Send(new SealStageWork("source-last")).Async();
                await trace.WaitAsync("overlapHandlerStarted");
                var relocation = context.StartRelocation();
                await WaitUntilAsync(() => sourceState.Handoff.CapturesSourceIngress);
                trace.ReleaseSealStageWork.TrySetResult();
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (await relocation.WaitAsync(TimeSpan.FromSeconds(15))).Outcome
                );
                var owner = context.SessionServices.GetRequiredService<ZLinkFrameworkRuntime>();
                Assert.True(
                    await owner
                        .WaitForSessionActorRouteAvailableAsync(
                            context.ActorId,
                            route.BindingToken,
                            CancellationToken.None
                        )
                        .AsTask()
                        .WaitAsync(TimeSpan.FromSeconds(15))
                );
                await context.SendFromSessionNodeAsync("target-first");
                await Task.WhenAll(
                    sourcePush.Task.WaitAsync(TimeSpan.FromSeconds(15)),
                    targetPush.Task.WaitAsync(TimeSpan.FromSeconds(15))
                );
                Assert.Equal(new[] { "source-last", "target-first" }, received.ToArray());
            }
        );
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public Task Bound_replay_survives_source_loss_only_after_the_session_receives_20(
        bool ackFirst,
        bool standalone
    ) => RunCapturedBoundRequestAsync(ackFirst, standalone, abortCapture: false);

    [Fact]
    public Task Blocked_spot_relocation_replays_the_bound_request_once_on_the_live_source() =>
        RunCapturedBoundRequestAsync(ackFirst: false, standalone: false, abortCapture: true);

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public Task Blocked_standalone_relocation_completes_the_bound_request_once(
        bool failRestore,
        bool shutdown
    ) => RunCapturedBoundRequestAsync(false, true, true, failRestore, shutdown);

    private static async Task RunCapturedBoundRequestAsync(
        bool ackFirst,
        bool standalone,
        bool abortCapture,
        bool failRestore = false,
        bool shutdown = false
    )
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = limit.Token;
        var capture = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var trace = new RelocationBehaviorTrace
        {
            SourceActorCaptureGate = capture.Task,
            ExpectedDeliveryNode = abortCapture ? "source" : "target",
            TargetActorRestoreGate = failRestore
                ? Task.FromException(new IOException("Target restore failed."))
                : Task.CompletedTask,
            ConfigureEntry = entry =>
                entry.Handlers.AddActorPacket<SealStageEntryPushHandler, BehaviorActor>(
                    nameof(SealStageWork)
                ),
        };
        trace.ReleaseSealStageWork.TrySetResult();
        var order = new ConcurrentQueue<ZlinkStreamMessageKind>();
        CommitResponseGateStore? replyStore = null;
        var reopen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        trace.BeforeTargetWorkReply = ct => new ValueTask(release.Task.WaitAsync(ct));
        await RunBoundMemberRelocationAsync(
            trace,
            async context =>
            {
                var owner = context.SessionServices.GetRequiredService<ZLinkFrameworkRuntime>();
                var session = owner
                    .GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                    .Node.RequestOperations;
                var source = context.Source;
                Assert.True(source.Runtime.TryGetActorBoundSession(context.ActorId, out var route));
                var operation = session.AllocateOperationId();
                var arrived = new TaskCompletionSource<string>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var admitted = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var core = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var result = new TaskCompletionSource<byte[]>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var completions = 0;
                var beforeRequest = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var received = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var handler = context.SessionServices.GetRequiredService<SealStageHandler>();
                var allowDelivery = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var sourceRid = source.LocalNodeRid;
                handler.InFlight = async (actor, cancellation) =>
                {
                    // The Session has decoded the request before 42. Release the packet
                    // only once the source is holding admitted work for state capture.
                    var dispatch = Assert.IsType<ZlinkStreamHeader>(
                        actor.Context.CurrentDispatchContext?.RuntimeState
                    );
                    var requestId = dispatch.RequestSeq!.Value.Value;
                    var capability = owner.TrackRemoteSessionActorRequest(
                        context.ActorId,
                        requestId,
                        actor.BindingToken
                    );
                    const uint flags = ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind;
                    var bound = owner._actorBoundSessionCoordinator.BoundRequestCallbacks(
                        context.ActorId,
                        requestId,
                        capability,
                        flags,
                        sourceRid
                    );
                    arrived.SetResult(actor.BindingToken);
                    await trace.WaitAsync("sourceStateCapturing");
                    var encoded = ZLinkStreamPacketPayloadCodec.Encode(
                        new BehaviorWork("direct"),
                        typeof(BehaviorWork),
                        owner.Registration.Codecs
                    );
                    var header = new ZlinkStreamHeader(
                        ZlinkStreamMessageKind.Request,
                        encoded.Codec,
                        ZlinkStreamHeaderFlags.HasRequestSeq,
                        dispatch.RequestSeq,
                        nameof(BehaviorWork),
                        ZlinkStreamMetadata.Empty,
                        dispatch.CorrelationId
                    );
                    using var head = Message.From(
                        ZLinkStreamProtocolDefaults.EncodeHeader(header).Span
                    );
                    using var body = Message.From(encoded.Payload.Span);
                    var parts = new[] { head, body };
                    var wire = ZLinkServiceWireCodec.CreateActorRecord(
                        true,
                        operation.Low,
                        operation,
                        new ActorRef(
                            context.ActorId,
                            route.ObjectGeneration,
                            RelocationBehaviorHost.MeshName,
                            source.LocalNodeRid
                        ),
                        route.TargetNodeGeneration,
                        route.AuthorityOwnerGeneration,
                        route.OwnerLeaseGeneration,
                        ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
                        0,
                        ZLinkServiceWireCodec.CreateActorBoundSessionTail(
                            route.SessionRid,
                            route.BindingGeneration,
                            route.AcceptedHighWater + 1
                        )
                    );
                    using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(
                        token,
                        cancellation
                    );

                    async ValueTask Deliver(byte[]? packet, Exception? failure)
                    {
                        Interlocked.Increment(ref completions);
                        if (failure is not null)
                        {
                            result.TrySetException(failure);
                            var error = ZLinkRequestFailureMapper.CreateSubmitException(
                                failure,
                                "Remote Actor packet"
                            );
                            packet = ZLinkActorReply
                                .FromError(
                                    error as ZLinkFrameworkException
                                        ?? new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.Unavailable,
                                            error.Message
                                        )
                                )
                                .ToFrame(header);
                        }
                        else
                        {
                            // Let the later push reach the Session before 33 submits its reply.
                            await allowDelivery.Task.WaitAsync(token);
                        }
                        await owner.DeliverRemoteActorReplyAsync(
                            context.ActorId,
                            requestId,
                            flags,
                            capability,
                            sourceRid,
                            sourceRid,
                            packet!,
                            owner.ShutdownToken
                        );
                        if (failure is null)
                            result.TrySetResult(Assert.IsType<byte[]>(packet));
                    }

                    var peer = session.RequireDirectPeer(
                        source.LocalNodeRid,
                        route.TargetNodeGeneration
                    );
                    using var record = ZLinkManagedMeshNode.EncodeMultipartRecord(
                        ZLinkServiceWireCodec.WriteServiceHeadBytes(wire),
                        parts
                    );
                    var pending = session.RegisterBoundRequest(
                        wire.ActorRequest,
                        Deliver,
                        bound.Lifetime,
                        bound.Reserve,
                        bound.Release
                    );
                    try
                    {
                        var reply = session.SubmitNativeWireAsync(
                            peer.PhysicalRoutingId,
                            record,
                            TimeSpan.FromSeconds(15),
                            out var admission,
                            lifetime.Token,
                            peer.Liveness
                        );
                        await admission;
                        admitted.TrySetResult();
                        // Observe the same native reply that the runtime consumes.
                        var terminal = reply.AsTask();
                        await session.ObserveActorReplyAsync(
                            operation.Low,
                            true,
                            new(terminal),
                            admission,
                            Deliver,
                            pending
                        );
                        try
                        {
                            await terminal;
                            core.SetResult();
                        }
                        catch (ZlinkRequestException failure)
                        {
                            core.SetException(failure);
                        }
                    }
                    finally
                    {
                        lifetime.Cancel();
                    }
                };
                using var subscription = context.Connector.On<BehaviorAck>(
                    (notice, _) =>
                    {
                        if (notice.Payload.Marker == "before-request")
                            beforeRequest.TrySetResult();
                        else
                        {
                            Assert.Equal("after-source-stop", notice.Payload.Marker);
                            received.TrySetResult();
                        }
                        return ValueTask.CompletedTask;
                    }
                );
                order.Clear();
                await context.SendFromSessionNodeAsync("before-request");
                await trace.WaitAsync("sealStagePushed:before-request@source");
                await beforeRequest.Task.WaitAsync(token);
                // Expire the ID-based route before the pending request starts its deadline.
                context.SessionTime.Advance(TimeSpan.FromSeconds(15));
                Assert.Equal(new[] { ZlinkStreamMessageKind.Send }, order.ToArray());
                Assert.True(source.Runtime.TryGetActorBoundSession(context.ActorId, out route));
                var request = context
                    .Connector.Request(new SealStageInFlightRequest())
                    .Timeout(TimeSpan.FromSeconds(20))
                    .Async<BehaviorAck>()
                    .AsTask();
                var bindingToken = await arrived.Task.WaitAsync(token);
                var move = context.StartRelocation();
                try
                {
                    await admitted.Task.WaitAsync(token);
                    await context.Backlog.WaitForBacklogAsync(context.ActorId).WaitAsync(token);
                    Assert.False(core.Task.IsCompleted);
                    if (abortCapture)
                    {
                        var failed = new TaskCompletionSource<Exception>(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        );
                        source.Runtime.ErrorSink.UnhandledCallbackException += error =>
                            failed.TrySetResult(error);
                        if (shutdown)
                            source.Runtime.DrainAdmission.ClaimShutdown();
                        if (failRestore)
                            capture.SetResult();
                        else
                            capture.SetException(new IOException("Source capture failed."));
                        release.SetResult();
                        allowDelivery.SetResult();
                        if (standalone && !shutdown)
                        {
                            var entered = trace.ObserveAsync("directWorkAdmitted");
                            await Task.WhenAny(entered, failed.Task, request).WaitAsync(token);
                            Assert.True(
                                entered.IsCompleted,
                                failed.Task.IsCompletedSuccessfully
                                    ? (await failed.Task).Message
                                    : "The source handler did not start."
                            );
                            var denied = Assert.Throws<ZLinkFrameworkException>(() =>
                            {
                                using var fresh = source.Runtime.EnterOperation();
                            });
                            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, denied.Kind);
                        }
                        if (shutdown)
                        {
                            var error = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
                                request.WaitAsync(token)
                            );
                            Assert.Equal(ZlinkStreamErrorCode.RemoteError, error.Error.Code);
                            Assert.StartsWith("shutting_down:", error.Error.Message);
                            await core.Task.WaitAsync(token);
                            Assert.Equal(1, Volatile.Read(ref completions));
                            Assert.Empty(trace.DeliveredMarkers);
                            // Shutdown rejects new application sends. Submit an already encoded
                            // push on the same binding to check the Session's ordering slot.
                            var push = ZLinkStreamPacketPayloadCodec.Encode(
                                new BehaviorAck("after-source-stop"),
                                typeof(BehaviorAck),
                                owner.Registration.Codecs
                            );
                            var pushHeader = new ZlinkStreamHeader(
                                ZlinkStreamMessageKind.Send,
                                push.Codec,
                                ZlinkStreamHeaderFlags.None,
                                null,
                                nameof(BehaviorAck),
                                ZlinkStreamMetadata.Empty,
                                ZlinkStreamCorrelation.Next()
                            );
                            var node = Assert.IsAssignableFrom<IZLinkBackendBoundSessionSend>(
                                source
                                    .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                                    .Node
                            );
                            await node.SendBoundSessionAsync(
                                session.RoutingId,
                                BoundSessionSendFixture.Record(
                                    context.ActorId,
                                    route.ObjectGeneration,
                                    sourceRid,
                                    route.TargetNodeGeneration,
                                    route.AuthorityOwnerGeneration,
                                    route.OwnerLeaseGeneration,
                                    route.BindingGeneration
                                ),
                                ZLinkStreamFrameCodec.Encode(
                                    ZLinkStreamProtocolDefaults.EncodeHeader(pushHeader).Span,
                                    push.Payload.Span
                                ),
                                token,
                                default
                            );
                            await received.Task.WaitAsync(token);
                            reopen.SetResult();
                            await move.WaitAsync(token);
                            return;
                        }
                        reopen.TrySetResult();
                        var blocked = await move.WaitAsync(token);
                        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, blocked.Outcome);
                        await Task.WhenAny(request, handler.Disconnected.Task).WaitAsync(token);
                        Assert.True(request.IsCompletedSuccessfully, request.Exception?.Message);
                        Assert.Equal("direct", (await request).Marker);
                        await core.Task.WaitAsync(token);
                        await result.Task.WaitAsync(token);
                        Assert.Equal(1, Volatile.Read(ref completions));
                        Assert.Equal("direct", Assert.Single(trace.DeliveredMarkers));
                        await source.StopAsync().WaitAsync(token);
                        Assert.False(source.Runtime.IsStarted);
                        return;
                    }
                    if (!ackFirst)
                    {
                        session.DisconnectPeer(source.LocalNodeRid);
                        var routeError = await Assert.ThrowsAsync<ZlinkRequestException>(() =>
                            core.Task.WaitAsync(token)
                        );
                        Assert.Equal(ZlinkRequestException.ErrorCode.NotFound, routeError.Result);
                        Assert.False(token.IsCancellationRequested);
                        var clientError = await Assert.ThrowsAsync<ZlinkStreamException>(() =>
                            request.WaitAsync(token)
                        );
                        Assert.Equal(ZlinkStreamErrorCode.RemoteError, clientError.Error.Code);
                        Assert.True(result.Task.IsFaulted);
                    }
                    capture.TrySetResult();
                    if (ackFirst)
                    {
                        await core.Task.WaitAsync(token);
                        Assert.False(result.Task.IsCompleted);
                        Assert.False(request.IsCompleted);
                        // The empty 20 tail closes Core admission. The pending bound
                        // request's Deliver callback belongs to the later 56 result.
                        Assert.Equal(0, Volatile.Read(ref completions));
                        Assert.Equal(new[] { ZlinkStreamMessageKind.Send }, order.ToArray());
                    }
                    var outcome = (await move.WaitAsync(token)).Outcome;
                    if (!ackFirst)
                    {
                        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, outcome);
                        Assert.False(result.Task.IsCompletedSuccessfully);
                        Assert.False(received.Task.IsCompleted);
                        Assert.Equal(1, Volatile.Read(ref completions));
                        Assert.Equal(
                            new[] { ZlinkStreamMessageKind.Send, ZlinkStreamMessageKind.Error },
                            order.ToArray()
                        );
                        return;
                    }
                    Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, outcome);
                    await source.StopAsync().WaitAsync(token);
                    Assert.False(result.Task.IsCompletedSuccessfully);
                    Assert.True(
                        await owner.WaitForSessionActorRouteAvailableAsync(
                            context.ActorId,
                            bindingToken,
                            token
                        )
                    );
                    var binding = await owner.GetSessionActorBindingAsync(
                        context.ActorId,
                        bindingToken
                    );
                    Assert.NotNull(binding);
                    try
                    {
                        await context.SendFromSessionNodeAsync("after-source-stop");
                    }
                    catch (ZLinkFrameworkException error)
                    {
                        var mesh = owner.GetMeshNodeRuntime(binding.MeshName).Node;
                        var peerRoute = mesh.ObservePeerRoute(
                            binding.Route.Ref.NodeRid,
                            binding.TargetNodeGeneration
                        );
                        throw new InvalidOperationException(
                            $"Actor send after source stop failed with route_node={binding.Route.Ref.NodeRid} target_node_generation={binding.TargetNodeGeneration} authority_owner_generation={binding.AuthorityOwnerGeneration} owner_lease_generation={binding.OwnerLeaseGeneration} selected_route_generation={peerRoute.SelectedGeneration} ready_route_generation={peerRoute.ReadyGeneration}.",
                            error
                        );
                    }
                    Assert.False(received.Task.IsCompleted);
                    release.TrySetResult();
                    // While publication holds 33, inspect its turn on the submission
                    // scheduler using another key so the inspection cannot wait on 33.
                    await replyStore!.Committed.Task.WaitAsync(token);
                    var target = context
                        .Target.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                        .Node.RequestOperations;
                    await target.ScheduleBindingSubmissionAsync(
                        new ZLinkManagedMeshNode.BoundSessionOrderKey(
                            context.ActorId,
                            default,
                            default,
                            0
                        ),
                        _ =>
                        {
                            Assert.NotNull(
                                target.BindingSubmissionTail(
                                    new ZLinkManagedMeshNode.BoundSessionOrderKey(
                                        context.ActorId,
                                        route.SessionNodeRid!.Value,
                                        route.SessionRid,
                                        route.BindingGeneration
                                    )
                                )
                            );
                            return ValueTask.CompletedTask;
                        },
                        token
                    );
                    replyStore.Release.TrySetResult();
                    await trace.WaitAsync("sealStagePushStarted:after-source-stop@target");
                    // With the reply slot held, 36 is queued behind 33 until delivery opens.
                    Assert.False(received.Task.IsCompleted);
                    allowDelivery.TrySetResult();
                    Assert.Equal("direct", (await request.WaitAsync(token)).Marker);
                    await result.Task.WaitAsync(token);
                    await received.Task.WaitAsync(token);
                    Assert.Equal("direct", Assert.Single(trace.DeliveredMarkers));
                    Assert.Equal(1, Volatile.Read(ref completions));
                    Assert.Equal(ackFirst, result.Task.IsCompletedSuccessfully);
                    var expected = ackFirst
                        ? ZlinkStreamMessageKind.Response
                        : ZlinkStreamMessageKind.Error;
                    Assert.Equal(
                        new[]
                        {
                            ZlinkStreamMessageKind.Send,
                            expected,
                            ZlinkStreamMessageKind.Send,
                        },
                        order.ToArray()
                    );
                }
                finally
                {
                    capture.TrySetResult();
                    release.TrySetResult();
                    allowDelivery.TrySetResult();
                    replyStore?.Release.TrySetResult();
                    reopen.TrySetResult();
                }
            },
            targetStore: ackFirst
                ? (inner, actorId, _) =>
                    replyStore = new CommitResponseGateStore(
                        inner,
                        actorId,
                        _ => true,
                        batch =>
                            batch.Mutations.Any(item =>
                                item is ZLinkStoreMutation.Put put
                                && put.Key.Value.StartsWith(
                                    "$zlink/relocation-reply/",
                                    StringComparison.Ordinal
                                )
                                && ZLinkRelocationReplyRow.Decode(put.Key, put.Bytes).Entry.Delivery
                                    == ZLinkRelocationCompletionDelivery.Pending
                            )
                    )
                : null,
            standalone: standalone,
            beforeReopen: standalone && abortCapture ? reopen.Task : null,
            receiveOrder: order
        );
        if (shutdown)
            Assert.Equal(
                new[]
                {
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamMessageKind.Error,
                    ZlinkStreamMessageKind.Send,
                },
                order.ToArray()
            );
        else if (abortCapture)
            Assert.Equal(
                new[] { ZlinkStreamMessageKind.Send, ZlinkStreamMessageKind.Response },
                order.ToArray()
            );
    }

    private sealed record BoundMemberRelocationContext(
        RelocationBehaviorHost Source,
        RelocationBehaviorHost Target,
        IServiceProvider SessionServices,
        ControllableTimeProvider SessionTime,
        IZlinkStreamConnector Connector,
        SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider Backlog,
        SessionOwnerLog SessionLog,
        string ActorId
    )
    {
        internal Task<ZLinkFrameworkRelocationResult> StartRelocation() =>
            Source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = TimeSpan.FromSeconds(10),
                    }
                )
                .AsTask();

        internal async Task SendFromSessionNodeAsync(string marker) =>
            await SessionServices
                .GetRequiredService<IZLinkActorClient>()
                .SendToActor(ActorId, new SealStageWork(marker))
                .Async();
    }

    // Source, target and a Session node with one Session-bound member Actor of
    // the SpotWide Spot "zone-2" on the source. With a seal timeout the Session
    // node runs on the real clock and the scenario ends the first connection.
    private static async Task RunBoundMemberRelocationAsync(
        RelocationBehaviorTrace trace,
        Func<BoundMemberRelocationContext, Task> scenario,
        Func<IZLinkLocationStore, string, RoutingId, IZLinkLocationStore>? targetStore = null,
        TimeSpan? sealTimeout = null,
        bool standalone = false,
        ConcurrentQueue<ZlinkStreamMessageKind>? receiveOrder = null,
        Task? beforeReopen = null,
        CanonicalRelocationTransportProbe? canonicalTransportProbe = null,
        SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider? targetBacklog = null
    )
    {
        using var debug = new SealStageDebugCapture();
        using var flow = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        )
            is { } path
            ? new TestHostMessageFlowListener(path + $".bound-member-{Guid.NewGuid():N}")
            : null;
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var backlog = new SpotWideMemberSealCaptureTests.HandoffBacklogLoggerProvider();
        var store = new ZLinkInMemoryLocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            true,
            relocateSpots: true,
            configureServices: services =>
            {
                services.AddLogging(logging => logging.AddProvider(backlog));
                if (beforeReopen is not null)
                    services.AddSingleton<IZLinkDrainExecutor>(provider =>
                    {
                        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
                        var operations = ZLinkDrainExecutionOperations.Create(
                            runtime,
                            provider.GetService<ZLinkLocationAutoConnectHost>(),
                            provider.GetService<ZLinkLocationRuntime>()
                        );
                        return new ZLinkFrameworkDrainExecutor(
                            runtime.ErrorSink,
                            operations with
                            {
                                DrainRelocationWorkloads = async control =>
                                {
                                    var outcome = await operations.DrainRelocationWorkloads(
                                        control
                                    );
                                    await beforeReopen.WaitAsync(control.CancellationToken);
                                    return outcome;
                                },
                            },
                            runtime.Registration.Locations.Options
                        );
                    });
            }
        );
        if (!standalone)
            _ = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("zone-2", RelocationBehaviorHost.SpotType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Async();
        var actorId = $"bound-member-{Guid.NewGuid():N}";
        _ = await source
            .Services.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(new BehaviorCreate(7))
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            targetStore?.Invoke(store, actorId, source.LocalNodeRid) ?? store,
            true,
            relocateSpots: true,
            canonicalTransportProbe: canonicalTransportProbe,
            configureServices: targetBacklog is null
                ? null
                : services => services.AddLogging(logging => logging.AddProvider(targetBacklog))
        );
        var builder = Host.CreateApplicationBuilder();
        var handler = new SealStageHandler();
        var sessionTime = new ControllableTimeProvider();
        var sessionLog = new SessionOwnerLog();
        builder.Logging.AddProvider(sessionLog);
        builder.Services.AddSingleton(handler);
        builder.Services.AddZLinkFramework(options =>
        {
            // Without a seal timeout the scenario checks replay and continuity
            // before the Session seal expires.
            if (sealTimeout is { } timeout)
                options.ConfigureLocations().SessionRelocationSealTimeout = timeout;
            else
                options.UseTestTimeProvider(sessionTime);
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            options
                .AddRouteMesh(RelocationBehaviorHost.MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix("aaa-session")
                .Objects()
                .Client();
            options
                .ConfigureDispatch()
                .Diagnostics.SetLevel(
                    flow is null ? ZLinkDiagnosticsLevel.Off : ZLinkDiagnosticsLevel.Detailed
                );
            options
                .AddStreamNode("bound-member-stream")
                .Bind("tcp://127.0.0.1:0")
                // Longer than any wait here, so only the seal can end a silent client.
                .SetHeartbeat(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(60))
                .EnableActorDispatch()
                .AddSession<SealStageSession>();
        });
        using var session = builder.Build();
        await session.StartAsync();
        try
        {
            using (var readyDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                await Task.WhenAll(
                    WaitForReadyPeersAsync(source.Services, 2, readyDeadline.Token),
                    WaitForReadyPeersAsync(target.Services, 2, readyDeadline.Token),
                    WaitForReadyPeersAsync(session.Services, 2, readyDeadline.Token)
                );
            sessionTime.Advance(TimeSpan.FromMilliseconds(1));
            await using var connector = CreateBoundMemberConnector(session.Services, receiveOrder);
            await connector.Connect.Async();
            await connector.Send(new SealStageBind(actorId)).Async();
            await handler.Bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (!standalone)
            {
                await connector.Request(new BeginBehaviorJoin("zone-2")).Async<BehaviorAck>();
                await trace.WaitAsync("publicJoinCompleted");
            }
            await scenario(
                new BoundMemberRelocationContext(
                    source,
                    target,
                    session.Services,
                    sessionTime,
                    connector,
                    backlog,
                    sessionLog,
                    actorId
                )
            );
            if (sealTimeout is null)
                Assert.False(handler.Disconnected.Task.IsCompleted);
            await connector.Close.Async();
        }
        finally
        {
            trace.ReleaseSealStageWork.TrySetResult();
            if (sealTimeout is null)
                await sessionTime.RunWithRealTimeAdvanceAsync(() => session.StopAsync());
            else
                await session.StopAsync();
        }
    }

    private static IZlinkStreamConnector CreateBoundMemberConnector(
        IServiceProvider session,
        ConcurrentQueue<ZlinkStreamMessageKind>? receiveOrder = null
    )
    {
        var options = new ZlinkStreamConnectorOptions
        {
            Endpoint = new Uri(
                session
                    .GetRequiredService<IZLinkFrameworkRuntime>()
                    .GetListenerStatus(ZLinkListenerKind.Stream, "bound-member-stream")
                    .Endpoint!
            ),
            DispatchMode = ZlinkStreamDispatchMode.Immediate,
            Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
            Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
        };
        return receiveOrder is null
            ? ZlinkStreamConnectorFactory.Create(options)
            : new ZlinkStreamConnector(
                options,
                async token => new RecordingConnection(
                    await ZlinkStreamTransportFactory.ConnectAsync(options, token),
                    receiveOrder
                )
            );
    }

    private sealed class RecordingConnection(
        IZlinkStreamConnection inner,
        ConcurrentQueue<ZlinkStreamMessageKind> order
    ) : IZlinkStreamConnection
    {
        private readonly ZlinkStreamHeaderCodec _codec = new();

        public async ValueTask<ZlinkStreamFrame> ReadFrameAsync(CancellationToken cancellationToken)
        {
            var frame = await inner.ReadFrameAsync(cancellationToken);
            var header = _codec.Decode(frame.Header, captureFlow: false);
            if (
                header.Kind is ZlinkStreamMessageKind.Response or ZlinkStreamMessageKind.Error
                || header.Name == nameof(BehaviorAck)
            )
                order.Enqueue(header.Kind);
            return frame;
        }

        public bool HasDatagramUnreliablePath => inner.HasDatagramUnreliablePath;

        public void SubmitDatagramUnreliable(
            ZlinkStreamOutboundFrame frame,
            byte channel,
            ZlinkStreamActor? actor,
            CancellationToken cancellationToken
        ) => inner.SubmitDatagramUnreliable(frame, channel, actor, cancellationToken);

        public ZlinkUdpReceiveDrops GetReceiveDrops() => inner.GetReceiveDrops();

        public ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken cancellationToken
        ) => inner.WriteAsync(buffer, cancellationToken);

        public ValueTask CloseAsync(CancellationToken cancellationToken) =>
            inner.CloseAsync(cancellationToken);
    }

    // Keep the committed Store state visible to the source while the target
    // has not received the commit response or refreshed its local authority.
    private sealed class CommitResponseGateStore(
        IZLinkLocationStore inner,
        string actorId,
        Func<ZLinkAuthoritySnapshot, bool> shouldHold,
        Func<ZLinkStoreWriteRequest, bool>? selectBatch = null,
        bool holdBeforeCommit = false
    ) : IZLinkLocationStore
    {
        private readonly ZLinkProviderLocationRepository reader = new(inner);

        internal TaskCompletionSource<ZLinkAuthoritySnapshot> Committed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly ZLinkStoreKey _actorKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );

        internal TaskCompletionSource BeforeCommit { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource AllowCommit { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                holdBeforeCommit
                && !AllowCommit.Task.IsCompleted
                && request.Mutations.Any(item =>
                    item is ZLinkStoreMutation.Put put && put.Key == _actorKey
                )
            )
            {
                BeforeCommit.TrySetResult();
                await AllowCommit.Task.WaitAsync(cancellationToken);
            }
            var result = await inner.WriteAsync(request, cancellationToken);
            if (
                result is ZLinkStoreWriteResult.Applied
                && !Release.Task.IsCompleted
                && (selectBatch is null || selectBatch(request))
            )
            {
                var authority = await reader.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                    cancellationToken
                );
                if (authority is ZLinkAuthorityReadResult.Found found && shouldHold(found.Snapshot))
                {
                    Committed.TrySetResult(found.Snapshot);
                    await Release.Task.WaitAsync(cancellationToken);
                }
            }
            return result;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
            await Task.Delay(TimeSpan.FromMilliseconds(5), deadline.Token);
    }

    private static async Task WaitForReadyPeersAsync(
        IServiceProvider services,
        int count,
        CancellationToken cancellationToken
    )
    {
        await foreach (
            var observed in services
                .GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(RelocationBehaviorHost.MeshName, cancellationToken)
        )
            if (observed.Status.ReadyPeerCount == count)
                return;
    }

    private static async Task WaitForStateAsync(
        IServiceProvider services,
        ZLinkFrameworkRuntimeState state,
        CancellationToken cancellationToken
    )
    {
        await foreach (
            var observed in services
                .GetRequiredService<IZLinkFrameworkRuntime>()
                .ObserveAsync(cancellationToken)
        )
            if (observed.Status.State == state)
                return;
    }
}

internal sealed record SealStageBind(string ActorId);

internal sealed record SealStageSessionInfoRequest;

internal sealed record SealStageSessionInfo(string SessionId, string ActorId, ulong Generation);

internal sealed record SealStageWork(string Marker);

internal sealed class SealStagePushHandler(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkSpotActorSendHandler<BehaviorTargetSpot, BehaviorActor, SealStageWork>
{
    public ValueTask HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        SealStageWork request,
        CancellationToken cancellationToken
    ) => SealStagePushHandlerSupport.PushAsync(trace, node, actor, request, cancellationToken);
}

internal sealed class SealStageEntryPushHandler(RelocationBehaviorTrace trace, BehaviorNode node)
    : IZLinkEntrySpotActorSendHandler<BehaviorEntrySpot, BehaviorActor, SealStageWork>
{
    public ValueTask HandleAsync(
        BehaviorEntrySpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        SealStageWork request,
        CancellationToken cancellationToken
    ) => SealStagePushHandlerSupport.PushAsync(trace, node, actor, request, cancellationToken);
}

internal static class SealStagePushHandlerSupport
{
    public static async ValueTask PushAsync(
        RelocationBehaviorTrace trace,
        BehaviorNode node,
        BehaviorActor actor,
        SealStageWork request,
        CancellationToken cancellationToken
    )
    {
        trace.Record("overlapHandlerStarted");
        await trace.ReleaseSealStageWork.Task.WaitAsync(cancellationToken);
        trace.Record($"sealStagePushStarted:{request.Marker}@{node.Name}");
        try
        {
            await actor.Context.BoundSession.Send(new BehaviorAck(request.Marker)).Async();
        }
        catch (Exception exception)
        {
            trace.Record($"sealStagePushFailed:{request.Marker}@{node.Name}:{exception.Message}");
            throw;
        }
        trace.Record($"sealStagePushed:{request.Marker}@{node.Name}");
        if (request.Marker == "after-relocation")
            trace.Record("afterRelocationPush");
    }
}

internal sealed class SealStageDebugCapture : IDisposable
{
    private readonly TextWriter original = Console.Error;
    private readonly StreamWriter? writer;

    internal SealStageDebugCapture()
    {
        if (Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH") is { } path)
        {
            writer = new StreamWriter(path + ".spot", append: true) { AutoFlush = true };
            Console.SetError(TextWriter.Synchronized(writer));
        }
    }

    public void Dispose()
    {
        Console.SetError(original);
        if (writer is not null)
            global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        writer?.Dispose();
    }
}

internal sealed record SealStageInFlightRequest;

internal sealed class SealStageHandler
{
    private readonly ConcurrentQueue<ZLinkStreamError> _errors = new();
    private string? _disconnectDetails;

    internal Func<ZLinkSessionActor, CancellationToken, Task>? InFlight { get; set; }

    internal TaskCompletionSource Bound { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Disconnected { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal void RecordError(ZLinkStreamError error) => _errors.Enqueue(error);

    internal void RecordDisconnected(IZLinkSessionContext context)
    {
        var runtime = (context as ZLinkSessionContext)?.SessionRuntime;
        var details = FormatServerDisconnect(
            context.SessionId,
            _errors.ToArray(),
            runtime?.TerminalCloseReason,
            runtime?.EgressStopReason,
            runtime?.TerminalDisposeOwnsClose,
            runtime?.TerminalFailure,
            Environment.StackTrace
        );
        Volatile.Write(ref _disconnectDetails, details);
        Disconnected.TrySetResult();
    }

    internal string FormatDisconnectDiagnostics(
        IZlinkStreamConnector connector,
        IEnumerable<string> connectorEvents
    )
    {
        var server =
            Volatile.Read(ref _disconnectDetails)
            ?? FormatServerDisconnect(
                "<unknown>",
                _errors.ToArray(),
                closeReason: null,
                egressStopReason: null,
                disposeOwnsClose: null,
                terminalFailure: null,
                stackTrace: null
            );
        var clientEvents = string.Join("; ", connectorEvents);
        return $"{server}; connectorCloseReason={connector.CloseReason?.ToString() ?? "<none>"}; connectorEvents=[{clientEvents}]";
    }

    internal static string FormatServerDisconnect(
        string sessionId,
        IReadOnlyList<ZLinkStreamError> errors,
        ZlinkStreamCloseReason? closeReason,
        ZLinkMessageFlowReason? egressStopReason,
        bool? disposeOwnsClose,
        Exception? terminalFailure,
        string? stackTrace
    )
    {
        var path = ClassifyDisconnectPath(errors, closeReason, disposeOwnsClose);
        var formattedErrors =
            errors.Count == 0
                ? "<none>"
                : string.Join(
                    ", ",
                    errors.Select(error =>
                        $"{error.Error}(message={error.Message ?? "<null>"}, nativeDisconnectReason={(error.DisconnectReason is { } reason ? $"{reason}({(int)reason})" : "<none>")})"
                    )
                );
        var stackSummary = FormatCompactStack(stackTrace);
        return $"session={sessionId}; path={path}; closeReason={closeReason?.ToString() ?? "<none>"}; egressStopReason={egressStopReason?.ToString() ?? "<none>"}; disposeOwnsClose={disposeOwnsClose?.ToString() ?? "<none>"}; terminalFailure={(terminalFailure is null ? "<none>" : $"{terminalFailure.GetType().Name}: {terminalFailure.Message}")}; sessionErrors=[{formattedErrors}]; onDisconnectedStack=[{stackSummary}]";
    }

    private static string ClassifyDisconnectPath(
        IReadOnlyList<ZLinkStreamError> errors,
        ZlinkStreamCloseReason? closeReason,
        bool? disposeOwnsClose
    )
    {
        if (errors.Any(static error => error.DisconnectReason is not null))
            return "native-disconnected";
        if (
            closeReason == ZlinkStreamCloseReason.ProtocolError
            || errors.Any(static error => error.Error == ZLinkStreamSessionError.Internal)
        )
            return "protocol-error";
        if (closeReason is ZlinkStreamCloseReason.IdleTimeout or ZlinkStreamCloseReason.HeartbeatTimeout)
            return "liveness-timeout";
        if (closeReason == ZlinkStreamCloseReason.ServerDrain || disposeOwnsClose == true)
            return "shutdown-or-drain";
        if (closeReason == ZlinkStreamCloseReason.ClientClose)
            return "session-close";
        if (closeReason == ZlinkStreamCloseReason.TransportError)
            return "transport-error";
        return "unknown";
    }

    private static string FormatCompactStack(string? stackTrace)
    {
        if (string.IsNullOrWhiteSpace(stackTrace))
            return "<none>";
        var frames = stackTrace
            .Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries)
            .Select(static line => line.Trim())
            .Where(static line =>
                !line.Contains("Environment.get_StackTrace", StringComparison.Ordinal)
                && !line.Contains("SealStageHandler.RecordDisconnected", StringComparison.Ordinal)
            )
            .Take(6);
        return string.Join(" <- ", frames);
    }
}

internal sealed class SealStageSession(
    IZLinkSessionContext context,
    IZLinkActorManager actors,
    SealStageHandler handler
) : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
    {
        handler.RecordDisconnected(Context);
        return ValueTask.CompletedTask;
    }

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
    {
        handler.RecordError(error);
        return ValueTask.CompletedTask;
    }

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage payload,
        CancellationToken cancellationToken
    )
    {
        if (dispatch.PacketName == nameof(SealStageBind))
        {
            var request = payload.Decode<SealStageBind>();
            var result = await actors
                .GetOrCreate(request.ActorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Async(cancellationToken);
            var actor = Assert.IsType<ZLinkActorCreateResult.Existing>(result).Actor;
            await Context.Actors.BindOrGetAsync(actor, cancellationToken);
            handler.Bound.TrySetResult();
            return;
        }
        if (dispatch.PacketName == nameof(SealStageInFlightRequest))
        {
            var actor = Assert.IsType<ZLinkSessionActor>(Context.Actors.Bound.Single());
            await handler.InFlight!(actor, cancellationToken);
            return;
        }
        if (dispatch.PacketName == nameof(SealStageSessionInfoRequest))
        {
            var actor = Context.Actors.Bound.Single().Ref;
            await Context
                .Client.Reply(
                    new SealStageSessionInfo(
                        Context.SessionId,
                        actor.ActorId,
                        actor.ObjectGeneration
                    )
                )
                .Async();
            return;
        }
        await Context.Actors.Bound.Single().RelayAsync(payload);
    }
}
