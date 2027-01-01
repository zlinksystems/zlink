using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorHandoffTests : IAsyncLifetime
{
    private readonly ActorStateLifetime _states = new();

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _states.DisposeAsync().AsTask();

    [Fact]
    public Task Empty_target_prefix_keeps_callback_send_behind_join_completion() =>
        TargetPrefixKeepsCallbackSendBehindJoinCompletion(includePrefix: false);

    [Fact]
    public Task Nonempty_target_prefix_keeps_callback_send_behind_join_completion() =>
        TargetPrefixKeepsCallbackSendBehindJoinCompletion(includePrefix: true);

    private async Task TargetPrefixKeepsCallbackSendBehindJoinCompletion(bool includePrefix)
    {
        const string handoffId = "join-callback-send";
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        Assert.True(
            state.Handoff.Import(
                CommitRequest(handoffId, includePrefix ? [HandoffFrame(1, 0)] : []),
                out _
            )
        );
        var prefixAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releasePrefix = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var joinCompleted = false;
        bool? completedWhenSendRan = null;
        var prefixCompletions = new List<bool>();
        var deliveries = new List<Task>();
        var start = state.Handoff.TargetActivation;
        var activation = ZLinkActorTargetActivation
            .CompleteAsync(
                static () => ValueTask.CompletedTask,
                async () =>
                {
                    _ = state.Handoff.PrepareImportedReplay([]);
                    _ = state.Handoff.AdmitDurablePrefix(
                        handoffId,
                        frame =>
                        {
                            var delivery = state.AdmitDurablePrefix([
                                new ZLinkActorDurableRecord(
                                    _ =>
                                    {
                                        state.Handoff.ClaimDurableFrame(frame);
                                        prefixCompletions.Add(joinCompleted);
                                        if (frame.RequestId == 2)
                                            completedWhenSendRan = joinCompleted;
                                        return ValueTask.CompletedTask;
                                    },
                                    ct => new ValueTask(start.WaitAsync(ct)),
                                    OnWithdrawable: take => frame.Withdraw = take,
                                    Ready: () => state.Handoff.DurablePrefixCanRun
                                ),
                            ])[0];
                            deliveries.Add(delivery);
                            return delivery;
                        }
                    );
                    prefixAdmitted.SetResult();
                    await releasePrefix.Task;
                },
                () =>
                {
                    joinCompleted = true;
                    return ValueTask.CompletedTask;
                },
                static () => ValueTask.CompletedTask,
                () =>
                {
                    state.Handoff.Complete(handoffId);
                    return ValueTask.CompletedTask;
                }
            )
            .AsTask();
        try
        {
            await prefixAdmitted.Task;
            Assert.False(start.IsCompleted);
            using var body = Message.From("OnJoinedActor-send");
            using var incoming = Frame(body, ActorRef("node-b", 1), "session-1", requestId: 2);
            // The send was accepted during OnJoinedActor; its receive pump runs
            // after prefix admission and before the public completion is queued.
            var capture = state.Handoff.TryCapture(incoming);
            if (capture == ZLinkActorHandoffCaptureResult.NotSealed)
                await state.ExecuteDispatchAsync(
                    _ =>
                    {
                        completedWhenSendRan = joinCompleted;
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                );
            else
                Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, capture);
        }
        finally
        {
            releasePrefix.TrySetResult();
            await activation;
        }
        await Task.WhenAll(deliveries);
        Assert.True(completedWhenSendRan);
        Assert.All(prefixCompletions, completed => Assert.True(completed));
        Assert.Equal(includePrefix ? 2 : 1, prefixCompletions.Count);
    }

    [Fact]
    public async Task Restored_source_prefix_remains_owned_by_the_next_relocation_barrier()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        using var turn = await state.ReserveHandoffRestoreBarrier().ClaimAsync();
        using var dispatch = state.EnterDispatch();
        state.Handoff.BeginCapture();
        Capture(state, "before", "session-1");
        state.Handoff.SealCapture();
        Capture(state, "held", "session-1");
        var delivered = new List<string>();
        state.Handoff.AbortCapture(
            (frame, start) =>
                state.AdmitDurablePrefix([
                    new ZLinkActorDurableRecord(
                        _ =>
                        {
                            state.Handoff.ClaimDurableFrame(frame);
                            delivered.Add(DecodeBody(frame));
                            return ValueTask.CompletedTask;
                        },
                        ct => new ValueTask(start.WaitAsync(ct)),
                        OnWithdrawable: take => frame.Withdraw = take,
                        Ready: () => state.Handoff.DurablePrefixCanRun
                    ),
                ])[0]
        );
        Assert.False(state.Handoff.IsSourceMigrationInProgress);
        Assert.Empty(delivered);
        await state.BeginHandoffCaptureAsync(CancellationToken.None);
        Assert.Equal(new[] { "before", "held" }, state.Handoff.SnapshotFrames().Select(DecodeBody));
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public async Task A_new_relocation_captures_the_unstarted_prefix_at_its_lifecycle_barrier()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        Assert.True(
            state.Handoff.Import(
                CommitRequest("before-next-move", new[] { HandoffFrame(1, 0), HandoffFrame(2, 1) }),
                out _
            )
        );
        _ = state.Handoff.PrepareImportedReplay([]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<ulong>();
        var start = state.Handoff.TargetActivation;
        var terminal = state.Handoff.AdmitDurablePrefix(
            "before-next-move",
            frame =>
                state.AdmitDurablePrefix(
                    new[]
                    {
                        new ZLinkActorDurableRecord(
                            async _ =>
                            {
                                state.Handoff.ClaimDurableFrame(frame);
                                order.Add(frame.RequestId);
                                if (frame.RequestId == 1)
                                {
                                    entered.SetResult();
                                    await finish.Task;
                                }
                            },
                            ct => new ValueTask(start.WaitAsync(ct)),
                            OnWithdrawable: take => frame.Withdraw = take
                        ),
                    }
                )[0]
        );
        state.Handoff.Complete("before-next-move");
        await entered.Task;
        var capture = state.BeginHandoffCaptureAsync(default).AsTask();
        finish.SetResult();
        Assert.Equal(0, await capture);
        await terminal;
        Assert.Equal(new ulong[] { 1 }, order);
        Assert.Equal(
            new ulong[] { 2 },
            state.Handoff.SnapshotFrames().Select(static frame => frame.RequestId)
        );
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public async Task Deferred_join_in_completion_takes_the_whole_unstarted_prefix()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        state.BindNativeActorRef(ActorRef("node-b", 7));
        state.BindActorInstance(new TestActor("actor-1"));
        Assert.True(
            state.Handoff.Import(
                CommitRequest(
                    "previous-completion",
                    new[] { HandoffFrame(1, 0), HandoffFrame(2, 1) }
                ),
                out _
            )
        );
        _ = state.Handoff.PrepareImportedReplay([]);
        var start = state.Handoff.TargetActivation;
        var order = new List<string>();
        var terminal = state.Handoff.AdmitDurablePrefix(
            "previous-completion",
            frame =>
                state.AdmitDurablePrefix(
                    new[]
                    {
                        new ZLinkActorDurableRecord(
                            _ =>
                            {
                                state.Handoff.ClaimDurableFrame(frame);
                                order.Add("handler");
                                return ValueTask.CompletedTask;
                            },
                            ct => new ValueTask(start.WaitAsync(ct)),
                            OnWithdrawable: take => frame.Withdraw = take,
                            Ready: () => state.Handoff.DurablePrefixCanRun
                        ),
                    }
                )[0]
        );
        Task? previousMove = null;
        await state.ExecuteRelocationCompletionAsync(
            7,
            _ =>
            {
                order.Add("OnJoinCompleted");
                Assert.Null(
                    state.ReserveDeferredJoinBarrier(
                        state.Actor!.Context.MeshName,
                        out previousMove
                    )
                );
                return ValueTask.CompletedTask;
            },
            default
        );
        Assert.NotNull(previousMove);
        state.Handoff.Complete("previous-completion");
        await previousMove;
        var barrier = state.ReserveDeferredJoinBarrierAfterTarget();
        using (await barrier.ClaimAsync())
        {
            order.Add("next-barrier");
            await state.Handoff.WithdrawDeferredSuffixAsync();
            state.Handoff.BeginCapture();
            Assert.Equal(
                new ulong[] { 1, 2 },
                state.Handoff.SnapshotFrames().Select(static frame => frame.RequestId)
            );
        }
        await terminal;
        Assert.Equal(new[] { "OnJoinCompleted", "next-barrier" }, order);
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public async Task DeferredJoin_TargetCompletionPreservesMembershipUntilRelease()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        Assert.True(state.Handoff.Import(CommitRequest("target", []), out _));
        _ = state.Handoff.PrepareImportedReplay([]);
        const string mesh = "target-mesh";
        Assert.Null(state.ReserveDeferredJoinBarrier(mesh, out var target));
        Assert.NotNull(target);
        state.Handoff.Complete("target");
        await target;
        await state.BeginHandlerActivationCompletion(() => true).Completion;
        try
        {
            var closed = Assert.Throws<ZLinkFrameworkException>(() =>
                state.ReserveDeferredJoinBarrierAfterTarget()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closed.Kind);
            var pending = Assert.Throws<ZLinkFrameworkException>(state.ReserveMembershipTransition);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, pending.Kind);
        }
        finally
        {
            state.ReleaseDeferredJoinBarrier(mesh);
        }
        state.ReserveMembershipTransition();
        state.ReleaseMembershipTransition();
    }

    [Fact]
    public async Task Discarded_deferred_join_restores_the_same_prefix_and_appends_captured_ingress_once()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        Assert.True(
            state.Handoff.Import(
                CommitRequest("discard-prefix", new[] { HandoffFrame(1, 0), HandoffFrame(2, 1) }),
                out _
            )
        );
        _ = state.Handoff.PrepareImportedReplay([]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tailFinished = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var order = new List<long>();
        var start = state.Handoff.TargetActivation;
        var terminal = state.Handoff.AdmitDurablePrefix(
            "discard-prefix",
            frame =>
                state.AdmitDurablePrefix(
                    new[]
                    {
                        new ZLinkActorDurableRecord(
                            async _ =>
                            {
                                state.Handoff.ClaimDurableFrame(frame);
                                order.Add(frame.ArrivalIndex);
                                if (frame.ArrivalIndex == 0)
                                {
                                    entered.SetResult();
                                    await finish.Task;
                                }
                                if (frame.ArrivalIndex == 2)
                                    tailFinished.SetResult();
                            },
                            ct => new ValueTask(start.WaitAsync(ct)),
                            OnWithdrawable: take => frame.Withdraw = take,
                            Ready: () => state.Handoff.DurablePrefixCanRun
                        ),
                    }
                )[0]
        );
        state.Handoff.Complete("discard-prefix");
        await entered.Task;
        var barrier = state.ReserveDeferredJoinBarrier("handoff-target-mesh", out var previous);
        Assert.Null(previous);
        using var body = Message.From("discarded-join-Q");
        using var q = Frame(body, ActorRef("node-b", 1), "session-Q");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(q));
        Assert.Empty(state.Handoff.EndDeferredJoinCapture());
        state.ReleaseDeferredJoinBarrier("handoff-target-mesh");
        barrier!.Discard();
        finish.SetResult();
        await terminal;
        await tailFinished.Task;
        Assert.Equal(new long[] { 0, 1, 2 }, order);
    }

    [Fact]
    public async Task Next_deferred_barrier_takes_the_unstarted_prefix_and_later_ingress()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        var initial = new[] { HandoffFrame(1, 0), HandoffFrame(2, 1) };
        Assert.True(state.Handoff.Import(CommitRequest("previous-move", initial), out _));
        _ = state.Handoff.PrepareImportedReplay([]);
        var firstStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var finishFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var nextBarrier = new TaskCompletionSource<ZLinkActorSerialExecutor.BarrierReservation>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var order = new System.Collections.Concurrent.ConcurrentQueue<ulong>();
        var start = state.Handoff.TargetActivation;
        var terminal = state.Handoff.AdmitDurablePrefix(
            "previous-move",
            frame =>
                state.AdmitDurablePrefix(
                    new[]
                    {
                        new ZLinkActorDurableRecord(
                            async _ =>
                            {
                                state.Handoff.ClaimDurableFrame(frame);
                                order.Enqueue(frame.RequestId);
                                if (frame.RequestId == 1)
                                {
                                    firstStarted.SetResult();
                                    await finishFirst.Task;
                                    var barrier = state.ReserveDeferredJoinBarrier(
                                        "handoff-target-mesh",
                                        out var previous
                                    );
                                    Assert.Null(previous);
                                    nextBarrier.SetResult(barrier!);
                                }
                            },
                            ct => new ValueTask(start.WaitAsync(ct)),
                            OnWithdrawable: take => frame.Withdraw = take
                        ),
                    }
                )[0]
        );
        state.Handoff.Complete("previous-move");
        await firstStarted.Task;
        using var body = Message.From("later-Q");
        using var q = Frame(body, ActorRef("node-b", 1), "session-Q");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(q));
        finishFirst.SetResult();
        var reserved = await nextBarrier.Task;
        using (await reserved.ClaimAsync())
        {
            await state.Handoff.WithdrawDeferredSuffixAsync();
            state.Handoff.BeginCapture();
            Assert.Equal(
                new ulong[] { 2, q.RequestId },
                state.Handoff.SnapshotFrames().Select(static frame => frame.RequestId)
            );
            Assert.Equal(
                new long[] { 1, 2 },
                state.Handoff.SnapshotFrames().Select(static frame => frame.ArrivalIndex)
            );
            Assert.Equal(new ulong[] { 1 }, order);
        }
        await terminal;
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public void MessageFollowCutover_PublishedRouteIsImmediatelyUsable()
    {
        var state = new ZLinkActorRuntimeState("actor-1", new ManualTimeProvider());
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 1);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, target);

        var resolution = state.Handoff.RouteFrame(source, source);
        Assert.Equal(ZLinkActorFrameRoute.MessageFollow, resolution.Route);
        var route = Assert.IsType<ZLinkActorMessageFollowRoute>(resolution.MessageFollowRoute);
        try
        {
            Assert.True(
                Zlink.Framework.Runtime.Spots.ZLinkActorMessageFollowDispatcher.CanFollow(
                    state,
                    source,
                    default
                )
            );
        }
        finally
        {
            state.Handoff.Reset();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Native_frame_reader_preserves_original_job_origin(bool local)
    {
        var origin = local ? ZLinkApplicationJobOrigin.Local : ZLinkApplicationJobOrigin.Remote;
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1),
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(1)
        );
        using var permit = await queue.AcquireAsync(default, origin);
        using var scope = ZLinkApplicationJobQueueInvocation.Enter(permit);
        var actor = ActorRef("node-a", 1);
        using var header = Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(Header("Packet")));
        using var body = Message.From("origin"u8);
        var headerPart = new ZLinkBackendActorPart(actor, default, default, 1, 0, header, true);
        var parts = new[]
        {
            headerPart,
            new ZLinkBackendActorPart(actor, default, default, 1, 0, body, false),
        };
        var index = 1;
        Assert.True(
            ZLinkSpotActorFrameReader.TryRead(
                permit.Origin,
                parts,
                ref index,
                headerPart,
                false,
                out var frame
            )
        );
        using (frame)
            Assert.Equal(origin, frame.Origin);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Restored_frame_capture_preserves_origin_without_a_permit_scope(bool local)
    {
        var origin = local ? ZLinkApplicationJobOrigin.Local : ZLinkApplicationJobOrigin.Remote;
        var actor = ActorRef("node-a", 1);
        using var body = Message.From("origin"u8);
        using var original = Frame(body, actor, "session-a");
        var captured = ZLinkActorHandoffFrames.Capture(original, 1) with { Origin = origin };
        using var restored = ZLinkActorHandoffFrames.Restore(actor, [captured]);
        Assert.Equal(origin, ZLinkActorHandoffFrames.Capture(restored[0], 2).Origin);
    }

    [Theory]
    [InlineData("abort")]
    [InlineData("reset")]
    [InlineData("shutdown")]
    public void AbandoningSourceHandoffReleasesItsMembershipNoticeOnce(string exit)
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCapture();
        var previousReleases = 0;
        var currentReleases = 0;
        handoff.SealCapture(new DisposeSpy(() => { }), () => previousReleases++);
        switch (exit)
        {
            case "abort":
                _ = handoff.AbortCapture();
                break;
            case "reset":
                handoff.Reset();
                break;
            case "shutdown":
                handoff.AbortRuntimeGeneration(new IOException("source stopped"));
                break;
        }
        Assert.Equal(1, previousReleases);

        handoff.BeginCapture();
        handoff.SealCapture(new DisposeSpy(() => { }), () => currentReleases++);
        Assert.Equal(0, currentReleases);
        _ = handoff.AbortCapture();
        Assert.Equal(1, previousReleases);
        Assert.Equal(1, currentReleases);
    }

    [Fact]
    public void Import_NewerHandoffSupersedesImportingTargetState()
    {
        var handoff = new ZLinkActorHandoffState("actor-superseded-target", TimeProvider.System);
        var first = CommitRequest("handoff-first", []);
        var second = CommitRequest("handoff-second", []);

        Assert.True(handoff.Import(first, out var firstPreparation));
        //  Spec 15 §4.2 makes the later identity the winner before target
        //  CAS. The target-stage owner has already run its abort cleanup;
        //  Import must therefore replace the per-Actor importing state rather
        //  than reject the later Restore as already active.
        Assert.True(handoff.Import(second, out _));

        var superseded = Assert.Throws<ZLinkFrameworkException>(() =>
            firstPreparation.GetAwaiter().GetResult()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, superseded.Kind);
    }

    [Fact]
    public void DeferredJoinCapture_PromotesQueuedFrameIntoCrossNodeJournal()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginDeferredJoinCapture();
        using var body = Message.From("queued-after-defer");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        handoff.BeginCapture();
        var journal = handoff.SnapshotFrames();
        Assert.Single(journal);
        Assert.Equal("queued-after-defer", DecodeBody(journal[0]));
        _ = handoff.AbortCapture();
    }

    [Fact]
    public void DeferredJoinCapture_ReleasesQueuedFrameForLocalReplay()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginDeferredJoinCapture();
        using var body = Message.From("queued-after-defer");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        var replay = handoff.EndDeferredJoinCapture();

        Assert.Single(replay);
        Assert.Equal("queued-after-defer", DecodeBody(replay[0]));
        Assert.Empty(handoff.EndDeferredJoinCapture());
    }

    [Fact]
    public void BoundSessionOneWayDuringDeferredJoin_IsCapturedWithExactBindingFence()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginDeferredJoinCapture();
        using var body = Message.From("one-way");
        var sourceNode = RoutingId.From("session-node");
        var sourceSession = RoutingId.From("session-1");
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "session-owner",
            11,
            sourceNode,
            13
        );
        var binding = new ZLinkActorBoundSessionHandoffFence(
            "actor-1",
            1,
            sourceSession,
            "binding-token",
            17,
            19
        );
        using var frame = new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            ActorRef("node-a", 1),
            ActorRef("node-a", 1),
            sourceNode,
            sourceSession,
            requestId: 0,
            flags: 0,
            routeContext: new ZLinkBackendActorRouteContext(
                new MeshOperationId(13, 19),
                0,
                23,
                29,
                31,
                IsBoundSessionRoute: true
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                null,
                "Packet",
                ZlinkStreamMetadata.Empty
            ),
            Message.From(body.AsReadOnlySpan()),
            sourceNodeGeneration: source.NodeGeneration,
            requestSource: source,
            applicationMetadata: ZLinkActorBoundSessionHandoffMetadata.Encode(binding)
        );

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(frame));
        state.Handoff.BeginCapture();
        var captured = Assert.Single(state.Handoff.SnapshotFrames());
        Assert.Equal(binding, captured.BoundSessionSource);
        Assert.Equal(source, captured.RequestSource);
        Assert.Equal("one-way", DecodeBody(captured));
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public void Blocked_bound_request_keeps_its_core_terminal_until_commit()
    {
        var actor = ActorRef("node-a", 1);
        using var body = Message.From("request"u8);
        using var original = Frame(body, actor, "session-a", ZlinkStreamMessageKind.Request);
        var calls = 0;
        var captured = ZLinkActorHandoffFrames.Capture(original, 1) with
        {
            RouteContext = original.RouteContext with { IsBoundSessionRoute = true },
            BoundTerminal = parts =>
            {
                Assert.Empty(parts);
                calls++;
                return SubmitResult.Ok;
            },
        };
        for (var attempt = 0; attempt < 2; attempt++)
        {
            using var restored = ZLinkActorHandoffFrames.Restore(actor, [captured]);
            Assert.Same(captured.BoundTerminal, restored[0].DirectReply);
            captured = ZLinkActorHandoffFrames.Capture(restored[0], attempt + 2);
            Assert.Equal(0, calls);
        }
        ZLinkActorHandoffFrames.CompleteBoundRequests([captured]);
        Assert.Equal(1, calls);
    }

    [Fact]
    public void BoundSessionRequestDuringTargetReplay_IsCapturedWithExactBindingFence()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        Assert.True(state.Handoff.Import(CommitRequest("handoff-target-request", []), out _));
        _ = state.Handoff.PrepareImportedReplay([]);

        var sourceNode = RoutingId.From("session-node");
        var sourceSession = RoutingId.From("session-1");
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "session-owner",
            11,
            sourceNode,
            13
        );
        var binding = new ZLinkActorBoundSessionHandoffFence(
            "actor-1",
            1,
            sourceSession,
            "binding-token",
            17,
            19
        );
        using var frame = new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            ActorRef("node-b", 1),
            ActorRef("node-b", 1),
            sourceNode,
            sourceSession,
            requestId: 23,
            flags: 1,
            routeContext: new ZLinkBackendActorRouteContext(
                new MeshOperationId(13, 19),
                0,
                23,
                29,
                31,
                ReplyRequestId: 23,
                ReplyFlags: 1,
                IsBoundSessionRoute: true
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(23),
                "Packet",
                ZlinkStreamMetadata.Empty
            ),
            Message.From("request"u8.ToArray()),
            sourceNodeGeneration: source.NodeGeneration,
            requestSource: source,
            applicationMetadata: ZLinkActorBoundSessionHandoffMetadata.Encode(binding)
        );

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(frame));

        var replay = state.Handoff.SnapshotFinalReplay();
        var captured = Assert.Single(replay);
        Assert.Equal((ulong)23, captured.RequestId);
        Assert.Equal(1U, captured.Flags);
        Assert.Equal(binding, captured.BoundSessionSource);
        Assert.Equal(source, captured.RequestSource);
        Assert.Equal((ulong)19, captured.RelocationReplyRouteId);
        Assert.Equal("request", DecodeBody(captured));
    }

    [Fact]
    public async Task DeferredJoinFromCapturedDispatchWaitsForPublicationWithoutWaitingForItsReply()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-1", []), out _));
        _ = handoff.PrepareImportedReplay([]);
        using var body = Message.From("captured-request");
        using var frame = Frame(body, ActorRef("node-b", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        var applicationReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var dispatch = handoff.TargetActivation;
        var replay = handoff.AdmitDurablePrefix(
            "handoff-1",
            captured =>
            {
                using (ExecutionContext.SuppressFlow())
                    return Task.Run(async () =>
                    {
                        await dispatch;
                        handoff.ClaimDurableFrame(captured);
                        await applicationReply.Task;
                    });
            }
        );
        handoff.OpenTransferredActorDispatch("handoff-1");
        var joinWait = Assert.IsAssignableFrom<Task>(handoff.BeginDeferredJoinCapture());
        Assert.False(joinWait.IsCompleted);
        Assert.False(replay.IsCompleted);

        handoff.Complete("handoff-1");
        await joinWait.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(replay.IsCompleted);
        applicationReply.SetResult();
        await replay.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void TargetReplayCompletion_ClosesCaptureAtTheEmptyBoundary()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-1", []), out _));
        _ = handoff.PrepareImportedReplay([]);

        using var body = Message.From("queued-during-replay");
        using var frame = Frame(body, ActorRef("node-b", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        var replay = handoff.SnapshotFinalReplay();
        Assert.Single(replay);
        Assert.False(handoff.TryCompleteTransferredActorReplay("handoff-1"));

        handoff.AcknowledgeReplayedFrame();
        Assert.True(handoff.TryCompleteTransferredActorReplay("handoff-1"));

        using var postCompletionBody = Message.From("after-replay");
        using var postCompletion = Frame(postCompletionBody, ActorRef("node-b", 1), "session-2");
        Assert.Equal(ZLinkActorHandoffCaptureResult.NotSealed, handoff.TryCapture(postCompletion));
        Assert.Empty(handoff.SnapshotFinalReplay());
    }

    [Fact]
    public void CaptureFenceFailureDoesNotReserveTheSourceOwnedReplyRoute()
    {
        var state = new ZLinkActorRuntimeState("actor-invalid-source-fence");
        state.Handoff.BeginCapture();
        var actor = ActorRef("node-a", 1);
        var sourceNodeRid = RoutingId.From("source-node");
        using var invalid = new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            actor,
            actor,
            sourceNodeRid,
            default,
            requestId: 29,
            flags: 0,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(31, 29),
                MessageFollowHopCount: 0,
                TargetNodeGeneration: 37,
                AuthorityOwnerGeneration: 41,
                OwnerLeaseGeneration: 43,
                ReplyRequestId: 29,
                ReplyFlags: 1
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(47),
                "Packet",
                ZlinkStreamMetadata.Empty
            ),
            Message.From(new byte[] { 53 }),
            sourceNodeGeneration: 59,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                61,
                sourceNodeRid,
                NodeGeneration: 67
            )
        );
        ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(invalid);
        Assert.Equal(29UL, invalid.RelocationReplyRouteId);
        Assert.Throws<ZLinkActorHandoffRejectedException>(() => state.Handoff.TryCapture(invalid));
        Assert.Empty(state.Handoff.SnapshotFrames());

        // The route is owned by the caller pending operation, not by a target
        // registry. A failed capture therefore leaves no receiver reservation
        // that could reject a later valid frame with the same correlation.
        using var valid = new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            actor,
            actor,
            sourceNodeRid,
            default,
            requestId: 29,
            flags: 1,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(59, 29),
                MessageFollowHopCount: 0,
                TargetNodeGeneration: 37,
                AuthorityOwnerGeneration: 41,
                OwnerLeaseGeneration: 43,
                ReplyRequestId: 29,
                ReplyFlags: 1
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(47),
                "Packet",
                ZlinkStreamMetadata.Empty
            ),
            Message.From(new byte[] { 71 }),
            sourceNodeGeneration: 59,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                61,
                sourceNodeRid,
                NodeGeneration: 59
            )
        );
        ZLinkActorInboundPipeline.EnsureRelocationReplyRoute(valid);
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(valid));
        Assert.Single(state.Handoff.SnapshotFrames());
    }

    [Fact]
    public void SourceIngressHold_DoesNotApplyFormerVolumeDefaults()
    {
        Assert.Equal(int.MaxValue, ZLinkBoundedIngressAdmission.SourceIngressHoldRecordCapacity);
        Assert.Equal(long.MaxValue, ZLinkBoundedIngressAdmission.SourceIngressHoldByteCapacity);

        var admission = new ZLinkBoundedIngressAdmission();
        for (var record = 0; record < 1_025; record++)
            Assert.True(admission.TryAcquire(1));
        Assert.True(admission.TryAcquire(16L * 1024 * 1024 + 1));
        Assert.Equal((1_026, 16L * 1024 * 1024 + 1_026), admission.Snapshot());
    }

    [Fact]
    public void SourceIngressHold_RecordBoundaryReturnsFullWithoutTakingOwnership()
    {
        var admission = new ZLinkBoundedIngressAdmission(
            recordCapacity: 2,
            byteCapacity: long.MaxValue
        );
        var handoff = new ZLinkActorHandoffState(
            "actor-1",
            TimeProvider.System,
            sourceIngressAdmission: admission
        );
        handoff.BeginCapture();
        using var body = Message.From("record");
        using var first = Frame(body, ActorRef("node-a", 1), "session-1");
        using var second = Frame(body, ActorRef("node-a", 1), "session-2");
        using var overflow = Frame(body, ActorRef("node-a", 1), "session-3");

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(first));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(second));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Full, handoff.TryCapture(overflow));
        var held = admission.Snapshot();
        Assert.Equal(2, held.Records);
        Assert.True(held.Bytes > 0);
        Assert.Equal(2, handoff.SnapshotFrames().Count);
    }

    [Fact]
    public void FinalJournalSeal_holds_later_ingress_in_the_commit_manifest()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCapture();
        using var body = Message.From("record");
        using var included = Frame(body, ActorRef("node-a", 1), "session-1");
        using var afterSeal = Frame(body, ActorRef("node-a", 1), "session-2");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(included));

        handoff.SealCapture();
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(afterSeal));
        var boundary = handoff.FreezeCaptureCommitBoundary();

        Assert.Equal(2UL, boundary.AcceptedHighWater);
        Assert.Equal(2, boundary.Frames.Count);
        Assert.Equal(
            new long[] { 0, 1 },
            boundary.Frames.Select(static frame => frame.ArrivalIndex)
        );
        _ = handoff.AbortCapture();
    }

    [Fact]
    public void FinalJournalHold_enforces_its_own_record_and_byte_bound()
    {
        var hold = new ZLinkBoundedIngressAdmission(recordCapacity: 1, byteCapacity: long.MaxValue);
        var handoff = new ZLinkActorHandoffState(
            "actor-1",
            TimeProvider.System,
            sourceHoldAdmission: hold
        );
        handoff.BeginCapture();
        handoff.SealCapture();
        using var body = Message.From("held");
        using var admitted = Frame(body, ActorRef("node-a", 1), "session-1");
        using var overflow = Frame(body, ActorRef("node-a", 1), "session-2");

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(admitted));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Full, handoff.TryCapture(overflow));
        Assert.Equal(1, hold.Snapshot().Records);
        Assert.Single(handoff.FreezeCaptureCommitBoundary().Frames);
        _ = handoff.AbortCapture();
        Assert.Equal((0, 0L), hold.Snapshot());
    }

    [Fact]
    public void FinalJournalAbort_restores_preseal_and_held_ingress_in_order()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "before-seal", "session-1");
        state.Handoff.SealCapture();
        Capture(state, "before-boundary", "session-1");
        var boundary = state.Handoff.FreezeCaptureCommitBoundary();
        Capture(state, "after-boundary", "session-1");

        Assert.Equal(2UL, boundary.AcceptedHighWater);
        Assert.Equal(
            ["before-seal", "before-boundary", "after-boundary"],
            state.Handoff.AbortCapture().Select(DecodeBody)
        );
    }

    [Fact]
    public void Abort_restore_acknowledges_only_FIFO_accepted_records_without_waiting_for_handlers()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "before", "session-1");
        state.Handoff.SealCapture();
        Capture(state, "held", "session-1");
        var restored = state.Handoff.WaitForSourceCompletionAsync(CancellationToken.None);
        var handlers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var accepted = new List<ZLinkActorHandoffFrame>();
        var refused = new InvalidOperationException("FIFO rejected the second record.");
        Assert.Same(
            refused,
            Assert.Throws<InvalidOperationException>(() =>
                state.Handoff.AbortCapture(
                    (frame, start) =>
                    {
                        Assert.False(start.IsCompleted);
                        if (accepted.Count != 0)
                            throw refused;
                        accepted.Add(frame);
                        return handlers.Task;
                    }
                )
            )
        );
        Assert.True(state.Handoff.BlocksLocalDispatch);
        Assert.False(restored.IsCompleted);
        Assert.Equal("held", DecodeBody(Assert.Single(state.Handoff.BeginAbortCaptureRestore())));
        state.Handoff.AbortCapture(
            (frame, _) =>
            {
                accepted.Add(frame);
                return handlers.Task;
            }
        );
        Assert.True(restored.IsCompletedSuccessfully);
        Assert.False(handlers.Task.IsCompleted);
        Assert.False(state.Handoff.BlocksLocalDispatch);
        Assert.Equal(new[] { "before", "held" }, accepted.Select(DecodeBody));
    }

    [Fact]
    public void FinalJournalAbort_keeps_dispatch_sealed_until_queue_restore_completes()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "before", "session-1");
        state.Handoff.SealCapture();
        Capture(state, "held", "session-1");

        var restored = state.Handoff.BeginAbortCaptureRestore();

        Assert.True(state.Handoff.BlocksLocalDispatch);
        Assert.Equal(new[] { "before", "held" }, restored.Select(DecodeBody));

        state.Handoff.AcknowledgeAbortRestoreEnqueued(restored[0].ArrivalIndex);
        var remaining = state.Handoff.BeginAbortCaptureRestore();
        Assert.Single(remaining);
        Assert.Equal("held", DecodeBody(remaining[0]));
        Assert.Throws<InvalidOperationException>(() => state.Handoff.CompleteAbortCaptureRestore());
        Assert.True(state.Handoff.BlocksLocalDispatch);
        state.Handoff.AcknowledgeAbortRestoreEnqueued(remaining[0].ArrivalIndex);
        state.Handoff.CompleteAbortCaptureRestore();

        Assert.False(state.Handoff.BlocksLocalDispatch);
        Assert.False(state.Handoff.IsSourceMigrationInProgress);
    }

    [Fact]
    public void Expired_source_lease_takes_each_captured_request_once_and_retires_its_route()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var source = ActorRef("node-a", 1);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();
        Capture(state, "before", "session-1", ZlinkStreamMessageKind.Request, flags: 1);
        state.Handoff.SealCapture();
        _ = state.Handoff.FreezeCaptureCommitBoundary();
        Capture(
            state,
            "after",
            "session-1",
            ZlinkStreamMessageKind.Request,
            requestId: 2,
            flags: 1
        );

        var pending = state.Handoff.ExpireSourceCapture(source);

        Assert.Equal(new[] { "before", "after" }, pending.Select(DecodeBody));
        Assert.All(
            pending,
            frame =>
                Assert.Equal(
                    ZlinkStreamMessageKind.Request,
                    ZLinkStreamProtocolDefaults.DecodeHeader(frame.Header).Kind
                )
        );
        Assert.Empty(state.Handoff.ExpireSourceCapture(source));
        Assert.Equal(
            ZLinkActorFrameRoute.Stale,
            state.Handoff.ResolveFrameRoute(source, source, out _)
        );
    }

    [Fact]
    public void FinalJournalCutover_relays_only_the_post_boundary_suffix()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "before-seal", "session-1");
        state.Handoff.SealCapture();
        Capture(state, "before-boundary", "session-1");
        var boundary = state.Handoff.FreezeCaptureCommitBoundary();
        Capture(state, "after-boundary", "session-1");

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Cutover(state, boundary.Frames.Count - 1, ActorRef("node-a", 1), ActorRef("node-b", 2))
        );

        var trailing = Cutover(
            state,
            boundary.Frames.Count,
            ActorRef("node-a", 1),
            ActorRef("node-b", 2)
        );

        Assert.Equal(["after-boundary"], trailing.Select(DecodeBody));
        state.Handoff.Reset();
    }

    [Fact]
    public async Task FinalJournalRuntimeCrash_releases_the_bounded_hold()
    {
        var hold = new ZLinkBoundedIngressAdmission(recordCapacity: 1, byteCapacity: long.MaxValue);
        var handoff = new ZLinkActorHandoffState(
            "actor-1",
            TimeProvider.System,
            sourceHoldAdmission: hold
        );
        handoff.BeginCapture();
        handoff.SealCapture();
        using var body = Message.From("held");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));
        _ = handoff.FreezeCaptureCommitBoundary();
        var completion = handoff.WaitForSourceCompletionAsync(CancellationToken.None);

        handoff.AbortRuntimeGeneration(new IOException("source crashed"));

        await Assert.ThrowsAsync<IOException>(() => completion);
        Assert.Equal((0, 0L), hold.Snapshot());
    }

    [Fact]
    public void TargetArrivalBacklog_does_not_clone_live_capacity_policy()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-1", []), out _));
        using var body = Message.From("target-arrival");
        using var admitted = Frame(body, ActorRef("node-b", 1), "session-1");
        using var overflow = Frame(body, ActorRef("node-b", 1), "session-2");

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(admitted));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(overflow));
        Assert.Equal(2, handoff.PrepareImportedReplay([]).Count);
        handoff.AcknowledgeReplayedFrame();
        handoff.AcknowledgeReplayedFrame();
        handoff.Complete("handoff-1");
    }

    [Fact]
    public async Task DeferredJoinDuringTargetReplay_WaitsAndStartsSourceCaptureAfterCompletion()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-1", []), out _));
        _ = handoff.PrepareImportedReplay([]);

        var targetCompletion = handoff.BeginDeferredJoinCapture();

        Assert.NotNull(targetCompletion);
        Assert.False(targetCompletion.IsCompleted);
        handoff.Complete("handoff-1");
        await targetCompletion.WaitAsync(TimeSpan.FromSeconds(1));

        using var body = Message.From("after-target-completion");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        handoff.BeginCapture();
        Assert.Equal(["after-target-completion"], handoff.SnapshotFrames().Select(DecodeBody));

        // A retry for the completed target remains idempotent while the next
        // source handoff is collecting its own accepted journal.
        handoff.Complete("handoff-1");
        _ = handoff.AbortCapture();
    }

    [Fact]
    public void DeferredJoinAfterCompletedTarget_StartsNewCaptureWithoutWaiting()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-completed", []), out _));
        _ = handoff.PrepareImportedReplay([]);
        handoff.Complete("handoff-completed");

        var targetCompletion = handoff.BeginDeferredJoinCapture();

        Assert.Null(targetCompletion);
        using var body = Message.From("new-join-after-completed-target");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        handoff.BeginCapture();
        Assert.Equal(
            ["new-join-after-completed-target"],
            handoff.SnapshotFrames().Select(DecodeBody)
        );
        _ = handoff.AbortCapture();
    }

    [Fact]
    public void TargetArrivalBacklog_RemainsSealedThroughJoinedNotification()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        Assert.True(handoff.Import(CommitRequest("handoff-1", []), out _));
        handoff.MarkAuthorityCommitted("handoff-1", 1, 1);
        Assert.True(handoff.TryBeginJoinedNotification("handoff-1"));
        using var body = Message.From("target-arrival");
        using var notifying = Frame(body, ActorRef("node-b", 1), "session-notifying");
        using var prepared = Frame(body, ActorRef("node-b", 1), "session-prepared");

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(notifying));
        handoff.CompleteJoinedNotification(
            "handoff-1",
            ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 1))
        );
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(prepared));

        Assert.Equal(2, handoff.PrepareImportedReplay([]).Count);
    }

    [Fact]
    public void SourceIngressHold_EncodedByteBoundaryIncludesJournalHeader()
    {
        using var body = Message.From("encoded-byte-boundary");
        using var first = Frame(body, ActorRef("node-a", 1), "session-1");
        using var second = Frame(body, ActorRef("node-a", 1), "session-2");
        var frozen = ZLinkActorHandoffFrames.Capture(first, 0);
        var oneRecordBytes = ZLinkActorHandoffFrames.CanonicalEncodedLength(frozen, first.Actor);
        Assert.True(oneRecordBytes > frozen.Body.LongLength);
        Assert.True(oneRecordBytes > frozen.Header.LongLength + frozen.Body.LongLength);
        var admission = new ZLinkBoundedIngressAdmission(
            recordCapacity: 2,
            byteCapacity: oneRecordBytes
        );
        var handoff = new ZLinkActorHandoffState(
            "actor-1",
            TimeProvider.System,
            sourceIngressAdmission: admission
        );
        handoff.BeginCapture();

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(first));
        Assert.Equal(ZLinkActorHandoffCaptureResult.Full, handoff.TryCapture(second));
        Assert.Equal((1, oneRecordBytes), admission.Snapshot());
    }

    [Fact]
    public void SourceIngressHold_AbortAndCutoverReleaseAdmissionOwnership()
    {
        var admission = new ZLinkBoundedIngressAdmission(2, 64 * 1024);
        var handoff = new ZLinkActorHandoffState(
            "actor-1",
            TimeProvider.System,
            sourceIngressAdmission: admission
        );
        using var body = Message.From("release");
        using var frame = Frame(body, ActorRef("node-a", 1), "session-1");
        handoff.BeginCapture();
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));

        Assert.Single(handoff.AbortCapture());
        Assert.Equal((0, 0L), admission.Snapshot());

        handoff.BeginCapture();
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, handoff.TryCapture(frame));
        _ = handoff.CutoverCaptureToMessageFollow(
            committedFrameCount: 0,
            ActorRef("node-a", 1),
            ActorRef("node-b", 1),
            "mesh-a",
            sourceNodeGeneration: 1,
            targetNodeGeneration: 2,
            sourceAuthorityOwnerGeneration: 1,
            targetAuthorityOwnerGeneration: 2,
            sourceOwnerLeaseGeneration: 1,
            targetOwnerLeaseGeneration: 2,
            duration: TimeSpan.FromSeconds(1)
        );

        Assert.Equal((0, 0L), admission.Snapshot());
        handoff.Reset();
        Assert.Equal((0, 0L), admission.Snapshot());
    }

    [Fact]
    public void MessageFollowFence_AcceptsNonContiguousIncreasingGenerations()
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCapture();

        var trailing = handoff.CutoverCaptureToMessageFollow(
            committedFrameCount: 0,
            ActorRef("node-a", 1),
            ActorRef("node-b", 1),
            "mesh-a",
            sourceNodeGeneration: 1,
            targetNodeGeneration: 2,
            sourceAuthorityOwnerGeneration: 1UL << 62,
            targetAuthorityOwnerGeneration: (1UL << 62) + 17,
            sourceOwnerLeaseGeneration: 3,
            targetOwnerLeaseGeneration: 4,
            duration: TimeSpan.FromSeconds(1)
        );

        Assert.Empty(trailing);
    }

    [Theory]
    [InlineData(12UL, 11UL)]
    [InlineData(12UL, 12UL)]
    [InlineData(12UL, 9223372036854775808UL)]
    [InlineData(9223372036854775808UL, 1UL)]
    public void MessageFollowFence_RejectsNonIncreasingOrOutOfRangeGenerations(
        ulong sourceGeneration,
        ulong targetGeneration
    )
    {
        var handoff = new ZLinkActorHandoffState("actor-1", TimeProvider.System);
        handoff.BeginCapture();

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            handoff.CutoverCaptureToMessageFollow(
                committedFrameCount: 0,
                ActorRef("node-a", 1),
                ActorRef("node-b", 1),
                "mesh-a",
                sourceNodeGeneration: 1,
                targetNodeGeneration: 2,
                sourceAuthorityOwnerGeneration: sourceGeneration,
                targetAuthorityOwnerGeneration: targetGeneration,
                sourceOwnerLeaseGeneration: 3,
                targetOwnerLeaseGeneration: 4,
                duration: TimeSpan.FromSeconds(1)
            )
        );
    }

    [Fact]
    public void InFlightHandoffOrder_PreservesArrivalOrder()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();

        Capture(state, "P1", "session-1");
        Capture(state, "P2", "session-1");
        Capture(state, "P3", "session-1");

        var frames = state.Handoff.SnapshotFrames();
        Assert.Equal(["P1", "P2", "P3"], frames.Select(DecodeBody));
    }

    [Fact]
    public void DirectOvertakesPrevented_ImportedBacklogStaysAheadOfTargetArrivals()
    {
        var source = new ZLinkActorRuntimeState("actor-1");
        source.Handoff.BeginCapture();
        Capture(source, "B1", "session-1");
        Capture(source, "B2", "session-1");

        var target = new ZLinkActorRuntimeState("actor-1");
        target.Handoff.Import(CommitRequest("handoff-1", source.Handoff.SnapshotFrames()), out _);
        Capture(target, "D1", "session-2");

        var frames = target.Handoff.PrepareImportedReplay([]);
        Assert.Equal(["B1", "B2", "D1"], frames.Select(DecodeBody));
    }

    [Fact]
    public void BoundSessionCrossMoveOrder_PreservesSessionRouteAndSequence()
    {
        var source = new ZLinkActorRuntimeState("actor-1");
        source.Handoff.BeginCapture();
        Capture(source, "S1", "bound-session");
        Capture(source, "S2", "bound-session");

        var target = new ZLinkActorRuntimeState("actor-1");
        target.Handoff.Import(CommitRequest("handoff-1", source.Handoff.SnapshotFrames()), out _);
        Capture(target, "S3", "bound-session");
        Capture(target, "S4", "bound-session");

        var frames = target.Handoff.PrepareImportedReplay([]);
        Assert.Equal(["S1", "S2", "S3", "S4"], frames.Select(DecodeBody));
        Assert.All(
            frames,
            frame =>
                Assert.Equal("bound-session", RoutingId.From(frame.SourceSessionRid).ToString())
        );
    }

    [Fact]
    public void MessageFollowThenReject_UsesBoundedDuration()
    {
        var time = new ManualTimeProvider();
        var state = new ZLinkActorRuntimeState("actor-1", time);
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(target);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, target, duration: TimeSpan.FromMilliseconds(50));

        Assert.Equal(
            ZLinkActorFrameRoute.MessageFollow,
            state.Handoff.ResolveFrameRoute(state.NativeActorRef, source, out var followed)
        );
        Assert.Equal(target, followed);

        time.Advance(TimeSpan.FromMilliseconds(150));
        Assert.Equal(
            ZLinkActorFrameRoute.MessageFollowExpired,
            state.Handoff.ResolveFrameRoute(state.NativeActorRef, source, out _)
        );
    }

    [Fact]
    public void MessageFollowRouteRemoval_ReplacesTheNodeActorEntry()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var firstSource = ActorRef("node-a", 1);
        var firstTarget = ActorRef("node-b", 2);
        var nextSource = ActorRef("node-a", 3);
        var nextTarget = ActorRef("node-c", 4);
        state.BindNativeActorRef(nextTarget);

        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, firstSource, firstTarget, duration: TimeSpan.FromSeconds(1));

        state.Handoff.CompleteSourceMigration();
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, nextSource, nextTarget, duration: TimeSpan.FromSeconds(1));

        Assert.Equal(
            ZLinkActorFrameRoute.Stale,
            state.Handoff.ResolveFrameRoute(state.NativeActorRef, firstSource, out _)
        );
        Assert.Equal(
            ZLinkActorFrameRoute.MessageFollow,
            state.Handoff.ResolveFrameRoute(state.NativeActorRef, nextSource, out var followed)
        );
        Assert.Equal(nextTarget, followed);
    }

    [Fact]
    public async Task TransferredActivation_ClearsRetiredSourceFollow_ButKeepsImportedTarget()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var previousSource = ActorRef("node-a", 1);
        var previousTarget = ActorRef("node-b", 2);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, previousSource, previousTarget, duration: TimeSpan.FromMinutes(1));

        state.Handoff.CompleteSourceMigration();

        var imported = HandoffFrame(3, arrivalIndex: 0);
        Assert.True(state.Handoff.Import(CommitRequest("handoff-return", [imported]), out _));

        await state.PrepareForTransferredActivationAsync(CancellationToken.None);

        Assert.Equal(
            ZLinkActorFrameRoute.Current,
            state.Handoff.ResolveFrameRoute(previousSource, previousSource, out _)
        );
        Assert.Equal(
            [imported.RequestId],
            state.Handoff.PrepareImportedReplay([]).Select(static frame => frame.RequestId)
        );
    }

    [Fact]
    public void MigratedAndDestroyedTransitions_PreserveThenReleaseBoundSessionIdentity()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        var sessionRid = RoutingId.From("session-1");
        state.BindNativeActorRef(target);
        state.BindSession(
            RoutingId.From("session-node"),
            sessionRid,
            "binding-1",
            objectGeneration: target.Generation,
            authorityOwnerGeneration: 1,
            meshName: ZLinkMeshName.FromBoundary("mesh-a", "meshName"),
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 1
        );
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, target, duration: TimeSpan.FromSeconds(1));

        state.RetireMigratedActorInstance(source);

        Assert.Equal(target, state.NativeActorRef);
        Assert.Equal(source, state.RetiredLocalActorRef);
        Assert.True(state.TryGetBoundSession(out var retained));
        Assert.Equal(sessionRid, retained.SessionRid);
        Assert.Equal("binding-1", retained.BindingToken);

        var released = state.ClearAfterDestroy();

        Assert.Equal(retained, released);
        Assert.Null(state.NativeActorRef);
        Assert.Null(state.RetiredLocalActorRef);
        Assert.False(state.TryGetBoundSession(out _));
    }

    [Fact]
    public void MigratedTransition_ClearsSourceBinding_BeforeTheNextLocalCreation()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var source = ActorRef("node-a", 1);

        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, ActorRef("node-b", 2), duration: TimeSpan.FromSeconds(1));

        state.RetireMigratedActorInstance(source);

        Assert.Null(state.NativeActorRef);
        Assert.Equal(source, state.RetiredLocalActorRef);
    }

    [Fact]
    public async Task BoundSessionPush_AfterSourceMigration_IsUnavailable()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        var source = ActorRef("node-a", 1);
        var sessionRid = RoutingId.From("session-1");
        var bindingToken = ZLinkActorBoundSessionBindingToken.Native(sessionRid);
        state.BindNativeActorRef(source);
        state.BindSession(
            source.NodeRid,
            sessionRid,
            bindingToken,
            objectGeneration: source.Generation,
            authorityOwnerGeneration: 1,
            meshName: ZLinkMeshName.FromBoundary("mesh-a", "meshName"),
            ownerLeaseGeneration: 1
        );
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, ActorRef("node-b", 2));
        state.RetireMigratedActorInstance(source);

        var coordinator = CreateBoundSessionPushCoordinator(state);
        using var frame = Message.From("push");
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                await coordinator.SendIfBoundToAsync(
                    state.ActorId,
                    bindingToken,
                    [frame],
                    CancellationToken.None
                ),
                "Bound session send"
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
    }

    [Fact]
    public async Task BoundSessionPush_AfterActorDestroy_IsNotFound()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        var actor = ActorRef("node-a", 1);
        var session = RoutingId.From("session-1");
        var bindingToken = ZLinkActorBoundSessionBindingToken.Native(session);
        state.BindNativeActorRef(actor);
        state.BindSession(
            actor.NodeRid,
            session,
            bindingToken,
            objectGeneration: actor.Generation,
            authorityOwnerGeneration: 1,
            meshName: ZLinkMeshName.FromBoundary("mesh-a", "meshName"),
            ownerLeaseGeneration: 1
        );
        state.ClearAfterDestroy();

        var coordinator = CreateBoundSessionPushCoordinator(state);
        using var frame = Message.From("push");
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                await coordinator.SendIfBoundToAsync(
                    state.ActorId,
                    bindingToken,
                    [frame],
                    CancellationToken.None
                ),
                "Bound session send"
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, failure.Kind);
    }

    private static ZLinkActorBoundSessionCoordinator CreateBoundSessionPushCoordinator(
        ZLinkActorRuntimeState state
    ) =>
        new(
            _ => state,
            () => null,
            _ => null,
            new ZLinkFrameworkRegistration(),
            () => CancellationToken.None
        );

    [Fact]
    public async Task RecreatingAfterMigration_DropsThePreservedRemoteBinding()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(target);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, target, duration: TimeSpan.FromSeconds(1));

        state.RetireMigratedActorInstance(source);

        var creation = new TaskCompletionSource<IZLinkActor>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var operation = await state.GetOrStartActorCreationAsync(
            "warrior",
            failIfExists: true,
            () => creation.Task,
            CancellationToken.None
        );

        Assert.Null(state.NativeActorRef);
        Assert.Equal(source, state.RetiredLocalActorRef);

        creation.SetException(new InvalidOperationException("test creation failure"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => operation.Task);
    }

    [Fact]
    public async Task NewActivationAfterMigration_ReopensTheClosedActorActivation()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var state = new ZLinkActorRuntimeState("actor-1", services: services);
        var source = ActorRef("node-a", 1);

        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();
        _ = Cutover(state, 0, source, ActorRef("node-b", 2), duration: TimeSpan.FromSeconds(1));

        state.RetireMigratedActorInstance(source);

        Assert.Throws<InvalidOperationException>(() => state.HandlerInstances);

        await state.PrepareForTransferredActivationAsync(CancellationToken.None);

        Assert.False(state.ContextInvalidated);
        Assert.NotNull(state.HandlerInstances);
    }

    [Fact]
    public void Relocation_Session_Route_Is_Hidden_Until_Authority_And_Ack_Complete()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.Import(CommitRequest("handoff-1", []), out _);
        Assert.Empty(state.Handoff.PrepareImportedReplay([]));
        var targetNode = RoutingId.From("target-node");
        var sessionNode = RoutingId.From("session-node");
        var sessionRid = RoutingId.From("session-rid");
        state.BindSession(
            sessionNode,
            sessionRid,
            "binding-1",
            bindingGeneration: 4,
            objectGeneration: 7,
            authorityOwnerGeneration: 11,
            meshName: ZLinkMeshName.FromBoundary("play", "meshName"),
            targetNodeGeneration: 4,
            ownerLeaseGeneration: 8,
            sessionOwnerNodeGeneration: 3,
            acceptedHighWater: 9
        );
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

        Assert.True(state.TryGetBoundSession(out var beforeAuthority));
        Assert.Equal((ulong)11, beforeAuthority.AuthorityOwnerGeneration);
        Assert.False(state.TryGetCommittedRelocationSessionRoute("handoff-1", out _));

        state.MarkRelocationSessionAuthorityCommitted(
            "handoff-1",
            new ZLinkBackendActorRef(targetNode, "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );
        Assert.True(state.RecordRelocatedSessionAccepted("binding-1", acceptedHighWater: 10));

        // Command 44 has no reply, so the binding follows the commit and not the route update.
        Assert.True(state.TryGetBoundSession(out var committed));
        Assert.Equal((ulong)12, committed.AuthorityOwnerGeneration);
        Assert.True(state.TryGetCommittedRelocationSessionRoute("handoff-1", out var firstCommit));
        Assert.True(
            state.TryGetCommittedRelocationSessionRoute("handoff-1", out var retriedCommit)
        );
        Assert.Equal(sessionNode, firstCommit.Route.NodeRid);
        Assert.Equal(firstCommit.Route.NodeRid, retriedCommit.Route.NodeRid);

        state.CompleteRelocationSessionRoute("handoff-1");

        Assert.True(state.Handoff.BlocksLocalDispatch);
        Assert.True(state.TryGetBoundSession(out var completed));
        Assert.Equal(sessionNode, completed.SessionNodeRid);
        Assert.Equal((ulong)7, completed.ObjectGeneration);
        Assert.Equal((ulong)12, completed.AuthorityOwnerGeneration);
        Assert.Equal("play", completed.MeshName.Value);
        Assert.Equal((ulong)5, completed.TargetNodeGeneration);
        Assert.Equal((ulong)9, completed.OwnerLeaseGeneration);
        Assert.Equal((ulong)10, completed.AcceptedHighWater);
        state.Handoff.Complete("handoff-1");
        Assert.False(state.Handoff.BlocksLocalDispatch);
    }

    [Fact]
    public void Relocation_Session_Route_Uses_Source_Fence_High_Water_Exactly_Once()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var targetNode = RoutingId.From("target-node");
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
            new ZLinkBackendActorRef(targetNode, "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

        Assert.True(state.RecordRelocatedSessionAccepted("binding-1", acceptedHighWater: 13));
        Assert.False(state.RecordRelocatedSessionAccepted("binding-1", acceptedHighWater: 11));

        state.CompleteRelocationSessionRoute("handoff-1");
        Assert.True(state.TryGetBoundSession(out var completed));
        Assert.Equal((ulong)13, completed.AcceptedHighWater);
    }

    [Fact]
    public void Relocation_Session_Route_Allows_Target_Outbound_After_Authority_Commit()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var targetNode = RoutingId.From("target-node");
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

        Assert.False(state.TryGetBoundSession(out _));
        state.MarkRelocationSessionAuthorityCommitted(
            "handoff-1",
            new ZLinkBackendActorRef(targetNode, "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

        var pushRoute = state.ResolveBoundSessionPush(close: false).Route;
        Assert.NotNull(pushRoute);
        Assert.Equal(pushRoute, state.ResolveBoundSessionPush(close: true).Route);
        Assert.True(state.TryGetBoundSession(out var outbound));
        Assert.Equal(sessionNode, outbound.SessionNodeRid);
        Assert.Equal(sessionRid, outbound.SessionRid);
        Assert.Equal("binding-1", outbound.BindingToken);
        Assert.Equal((ulong)12, outbound.AuthorityOwnerGeneration);
        Assert.Equal((ulong)5, outbound.TargetNodeGeneration);
        Assert.Equal((ulong)9, outbound.OwnerLeaseGeneration);

        state.CompleteRelocationSessionRoute("handoff-1");
        Assert.True(state.TryGetBoundSession(out var completed));
        Assert.Equal(outbound, completed);
    }

    [Fact]
    public void Relocation_Session_Route_Prefers_Target_Outbound_Over_Stale_Source_Binding()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var targetNode = RoutingId.From("target-node");
        var sessionNode = RoutingId.From("session-node");
        var sessionRid = RoutingId.From("session-rid");
        state.BindSession(
            sessionNode,
            sessionRid,
            "binding-1",
            bindingGeneration: 4,
            objectGeneration: 7,
            authorityOwnerGeneration: 11,
            meshName: ZLinkMeshName.FromBoundary("play", "meshName"),
            targetNodeGeneration: 4,
            ownerLeaseGeneration: 8,
            sessionOwnerNodeGeneration: 3,
            acceptedHighWater: 9
        );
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
            new ZLinkBackendActorRef(targetNode, "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

        Assert.True(state.TryGetBoundSession(out var outbound));
        Assert.Equal((ulong)12, outbound.AuthorityOwnerGeneration);
        Assert.Equal((ulong)5, outbound.TargetNodeGeneration);
        Assert.Equal((ulong)9, outbound.OwnerLeaseGeneration);
    }

    [Fact]
    public void Pending_Relocation_Disconnect_Uses_The_Target_Projection_And_Keeps_The_Route_Update()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var targetNode = RoutingId.From("target-node");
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
            new ZLinkBackendActorRef(targetNode, "actor-1", 7),
            targetAuthorityOwnerGeneration: 12,
            targetMeshName: ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

        using var disconnect = Message.From(
            ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                sessionNode,
                bindingGeneration: 4,
                sessionOwnerNodeGeneration: 3
            )
        );

        Assert.True(
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                disconnect,
                out var bindingToken,
                out _
            )
        );
        Assert.Equal("binding-1", bindingToken);

        state.UnbindSession(bindingToken);

        // The Session owner drops an update of a binding it no longer has.
        Assert.True(state.TryGetCommittedRelocationSessionRoute("handoff-1", out _));
        Assert.False(state.TryGetBoundSession(out _));
    }

    [Fact]
    public void HandoffCompletion_RequiresMatchingTransfer()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.Import(CommitRequest("handoff-1", []), out _);

        Assert.Throws<InvalidOperationException>(() => state.Handoff.Complete("handoff-other"));
        Assert.Throws<InvalidOperationException>(() => state.Handoff.Complete("handoff-1"));
        Assert.Empty(state.Handoff.PrepareImportedReplay([]));
        Assert.Empty(state.Handoff.SnapshotFinalReplay());
        state.Handoff.Complete("handoff-1");
    }

    [Fact]
    public async Task LocalDispatch_IsRejectedWhileHandoffOwnsTheActor()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        var invoked = false;
        state.Handoff.BeginCapture();

        var exception = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await state.ExecuteDispatchAsync(
                _ =>
                {
                    invoked = true;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, exception.Kind);
        Assert.False(invoked);
        _ = state.Handoff.AbortCapture();
    }

    [Fact]
    public async Task DispatchOwnership_DoesNotEscapeIntoAChildTask()
    {
        var state = _states.Track(new ZLinkActorRuntimeState("actor-1"));
        var childStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseChild = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? escapedChild = null;
        var childTransitionSubmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        await state.ExecuteDispatchAsync(
            _ =>
            {
                escapedChild = Task.Run(async () =>
                {
                    childStarted.TrySetResult();
                    await releaseChild.Task;
                    var transition = state.ExecuteHandoffTransitionAsync(
                        () => true,
                        CancellationToken.None
                    );
                    childTransitionSubmitted.TrySetResult();
                    await transition;
                });
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        await childStarted.Task;

        var secondEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSecond = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondDispatch = state
            .ExecuteDispatchAsync(
                async _ =>
                {
                    secondEntered.TrySetResult();
                    await releaseSecond.Task;
                },
                CancellationToken.None
            )
            .AsTask();
        await secondEntered.Task;

        releaseChild.TrySetResult();
        await childTransitionSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(escapedChild!.IsCompleted);

        releaseSecond.TrySetResult();
        await secondDispatch;
        await escapedChild;
    }

    [Fact]
    public void SourceCommitSnapshot_RetainsFramesForRollback_AndReturnsOnlyTrailingFramesOnSuccess()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "B1", "session-1");
        Capture(state, "B2", "session-1");

        var committed = state.Handoff.SnapshotFrames();
        Capture(state, "T1", "session-1");

        Assert.Equal(["B1", "B2"], committed.Select(DecodeBody));
        var trailing = Cutover(
            state,
            committed.Count,
            ActorRef("node-a", 1),
            ActorRef("node-b", 2)
        );
        Assert.Equal(["T1"], trailing.Select(DecodeBody));
        state.Handoff.Reset();
    }

    [Fact]
    public void AbortedCapture_ReturnsEveryFrameForLocalReplay()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(state, "B1", "session-1");
        Capture(state, "B2", "session-1");

        Assert.Equal(["B1", "B2"], state.Handoff.AbortCapture().Select(DecodeBody));
    }

    [Fact]
    public void PausedCapture_RetainsEveryFrameUntilRemoteCompletionCommits()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var sourceActor = ActorRef("node-a", 1);
        state.BindNativeActorRef(sourceActor);
        state.Handoff.BeginCapture();
        Capture(state, "B1", "session-1");
        var committed = state.Handoff.SnapshotFrames();
        Capture(state, "T1", "session-1");

        Assert.Equal(["B1", "T1"], state.Handoff.AbortCapture().Select(DecodeBody));
        Assert.Equal(
            ZLinkActorFrameRoute.Current,
            state.Handoff.ResolveFrameRoute(sourceActor, sourceActor, out _)
        );
        state.Handoff.BeginCapture();
        Capture(state, "B1", "session-1");
        Capture(state, "T1", "session-1");
        Assert.Equal(
            ["T1"],
            Cutover(state, committed.Count, sourceActor, ActorRef("node-b", 2)).Select(DecodeBody)
        );
        Assert.Throws<InvalidOperationException>(() => state.Handoff.AbortCapture());
        state.Handoff.Reset();
    }

    [Fact]
    public void ImportedCapture_PlacesSourceTrailingFramesBeforeTargetArrivals()
    {
        var source = new ZLinkActorRuntimeState("actor-1");
        source.Handoff.BeginCapture();
        Capture(source, "B1", "session-1");
        var initial = source.Handoff.SnapshotFrames();
        Capture(source, "T1", "session-1");
        var trailing = Cutover(source, initial.Count, ActorRef("node-a", 1), ActorRef("node-b", 2));

        var target = new ZLinkActorRuntimeState("actor-1");
        var commit = CommitRequest("handoff-1", initial);
        Assert.True(target.Handoff.Import(commit, out _));
        Capture(target, "D1", "session-2");

        var replay = target.Handoff.PrepareImportedReplay(trailing);
        Assert.Equal(["B1", "T1", "D1"], replay.Select(DecodeBody));
        foreach (var _ in replay)
            target.Handoff.AcknowledgeReplayedFrame();
        Assert.Empty(target.Handoff.PrepareImportedReplay(trailing));
        Assert.False(target.Handoff.Import(commit, out _));
    }

    [Fact]
    public void ReplayAcknowledgement_RetainsTheFailedSuffixForRetry()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.Import(CommitRequest("handoff-1", []), out _);
        Capture(state, "P1", "session-1");
        Capture(state, "P2", "session-1");
        Capture(state, "P3", "session-1");

        Assert.Equal(
            ["P1", "P2", "P3"],
            state.Handoff.PrepareImportedReplay([]).Select(DecodeBody)
        );
        state.Handoff.AcknowledgeReplayedFrame();

        Assert.Equal(["P2", "P3"], state.Handoff.PrepareImportedReplay([]).Select(DecodeBody));
    }

    [Fact]
    public void ReplayAcknowledgement_UsesTheRestoredFrameArrivalIdentity()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.Import(CommitRequest("handoff-1", []), out _);
        Capture(state, "P1", "session-1");
        Capture(state, "P2", "session-1");
        Capture(state, "P3", "session-1");

        var replay = state.Handoff.PrepareImportedReplay([]);
        Assert.Equal([0L, 1L, 2L], replay.Select(frame => frame.ArrivalIndex));

        // Replay dispatch can overlap with another preserved snapshot. The
        // acknowledgement must remove the frame that was actually dispatched,
        // not whatever frame currently happens to be at the head.
        state.Handoff.AcknowledgeReplayedFrame(replay[1].ArrivalIndex);

        Assert.Equal(["P1", "P3"], state.Handoff.PrepareImportedReplay([]).Select(DecodeBody));
    }

    [Fact]
    public void SourceCutover_AtomicallyStopsCaptureAndStartsMessageFollow()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();
        Capture(state, "P1", "session-1");

        var trailing = Cutover(state, 0, source, target);

        Assert.Equal(["P1"], trailing.Select(DecodeBody));
        using var body = Message.From(System.Text.Encoding.UTF8.GetBytes("after-cutover"));
        using var frame = Frame(body, source, "session-1");
        Assert.Equal(ZLinkActorHandoffCaptureResult.NotSealed, state.Handoff.TryCapture(frame));
        Assert.Equal(
            ZLinkActorFrameRoute.MessageFollow,
            state.Handoff.ResolveFrameRoute(state.NativeActorRef, source, out var followed)
        );
        Assert.Equal(target, followed);
    }

    [Fact]
    public async Task MessageFollowOperationalMarkers_DoNotExposeObjectIdentityOrGeneration()
    {
        const string registeredMarker = "message_follow_registered";
        const string routeRemovedMarker = "message_follow_route_removed entries=0";
        var markers = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var removed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var time = new ControllableTimeProvider();
        var state = new ZLinkActorRuntimeState(
            "actor-private-42",
            time,
            handoffDiagnostic: marker =>
            {
                markers.Enqueue(marker);
                if (marker == routeRemovedMarker)
                    removed.TrySetResult();
            }
        );
        var source = ActorRef("node-a", 41);
        var target = ActorRef("node-b", 42);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();

        var followScheduled = time.WaitForNextTimerAsync(TimeSpan.FromMilliseconds(10));
        _ = Cutover(state, 0, source, target, duration: TimeSpan.FromMilliseconds(10));
        await followScheduled.WaitAsync(TimeSpan.FromSeconds(1));

        var registered = Assert.Single(
            markers,
            marker => marker.StartsWith(registeredMarker, StringComparison.Ordinal)
        );
        Assert.Contains(registeredMarker, registered);
        Assert.Contains("source_rid=node-a", registered);
        Assert.Contains("target_rid=node-b", registered);
        Assert.DoesNotContain("actor=", registered);
        Assert.DoesNotContain("generation=", registered);
        Assert.DoesNotContain("actor-private-42", registered);

        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(10));
        await removed.Task.WaitAsync(TimeSpan.FromSeconds(1));

        Assert.Contains(routeRemovedMarker, markers);
        Assert.All(
            markers,
            marker =>
            {
                Assert.DoesNotContain("actor=", marker);
                Assert.DoesNotContain("generation=", marker);
                Assert.DoesNotContain("actor-private-42", marker);
            }
        );
    }

    [Fact]
    public async Task SafeToShutdown_TokenReleases_OnlyAfterFollowDurationAndRetransmissionWindow()
    {
        var time = new ControllableTimeProvider();
        var state = new ZLinkActorRuntimeState("actor-1", time);
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();

        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.Handoff.PendingShutdownToken = new DisposeSpy(() => released.TrySetResult());

        var followDuration = TimeSpan.FromMilliseconds(15);
        var retransmissionWindow = TimeSpan.FromMilliseconds(60);
        var followScheduled = time.WaitForNextTimerAsync(followDuration);
        var windowScheduled = time.WaitForNextTimerAsync(retransmissionWindow - followDuration);
        _ = Cutover(
            state,
            0,
            source,
            target,
            duration: followDuration,
            retransmissionWindow: retransmissionWindow
        );
        // SafeToShutdown waits for the window even after S4.

        await followScheduled.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(released.Task.IsCompleted);
        time.AdvanceMonotonic(followDuration);
        await windowScheduled.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(
            released.Task.IsCompleted,
            "the obligation must still hold once S4 elapses but the retransmission window has not"
        );

        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(44));
        Assert.False(released.Task.IsCompleted);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(1));

        await released.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.True(released.Task.IsCompleted);
    }

    [Fact]
    public async Task SafeToShutdown_TokenWaitsAcrossMaximumTimerDelayChunks()
    {
        var time = new ControllableTimeProvider();
        var state = new ZLinkActorRuntimeState("actor-1", time);
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();

        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.Handoff.PendingShutdownToken = new DisposeSpy(() => released.TrySetResult());

        var maximumTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1L);
        var followTail = TimeSpan.FromDays(1);
        var retransmissionTail = TimeSpan.FromDays(5);
        var followDuration = maximumTimerDelay + followTail;
        var retransmissionWindow = followDuration + retransmissionTail;
        var firstFollowChunk = time.WaitForNextTimerAsync(maximumTimerDelay);
        var finalFollowChunk = time.WaitForNextTimerAsync(followTail);
        _ = Cutover(
            state,
            0,
            source,
            target,
            duration: followDuration,
            retransmissionWindow: retransmissionWindow
        );

        await firstFollowChunk.WaitAsync(TimeSpan.FromSeconds(1));
        time.AdvanceMonotonic(maximumTimerDelay);
        await finalFollowChunk.WaitAsync(TimeSpan.FromSeconds(1));
        var finalRetransmissionChunk = time.WaitForNextTimerAsync(retransmissionTail);
        time.AdvanceMonotonic(followTail);
        await finalRetransmissionChunk.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(released.Task.IsCompleted);

        time.AdvanceMonotonic(retransmissionTail);
        await released.Task.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task SafeToShutdown_TokenReleases_OnAbortBeforeMessageFollowCommits()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        state.Handoff.SealCapture();

        var released = false;
        state.Handoff.PendingShutdownToken = new DisposeSpy(() => released = true);

        state.Handoff.AbortCapture();

        Assert.True(released);
        await Task.CompletedTask;
    }

    [Fact]
    public async Task RouteConvergenceMetric_RecordsAtFollowDuration_IndependentOfRetransmissionWindow()
    {
        var measurements = new List<(double Value, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name == "zlink.relocation.route_convergence"
                )
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<double>(
            (_, value, tags, _) => measurements.Add((value, tags.ToArray()))
        );
        listener.Start();

        var time = new ControllableTimeProvider();
        var state = new ZLinkActorRuntimeState("actor-1", time);
        var source = ActorRef("node-a", 1);
        var target = ActorRef("node-b", 2);
        state.BindNativeActorRef(source);
        state.Handoff.BeginCapture();
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.Handoff.PendingShutdownToken = new DisposeSpy(() => released.TrySetResult());
        var followDuration = TimeSpan.FromMilliseconds(15);
        var retransmissionWindow = TimeSpan.FromMilliseconds(150);
        var followScheduled = time.WaitForNextTimerAsync(followDuration);
        var windowScheduled = time.WaitForNextTimerAsync(retransmissionWindow - followDuration);
        _ = Cutover(
            state,
            0,
            source,
            target,
            duration: followDuration,
            retransmissionWindow: retransmissionWindow
        );
        // Route convergence records S4 while the retransmission window remains open.

        await followScheduled.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Empty(measurements);
        time.AdvanceMonotonic(followDuration);
        await windowScheduled.WaitAsync(TimeSpan.FromSeconds(1));

        var measurement = Assert.Single(measurements);
        Assert.Contains(
            measurement.Tags,
            tag => tag.Key == "unit_kind" && Equals(tag.Value, "actor")
        );
        Assert.False(
            released.Task.IsCompleted,
            "the SafeToShutdown obligation is still open while the retransmission window continues"
        );
        Assert.Equal(followDuration.TotalSeconds, measurement.Value);
        time.AdvanceMonotonic(retransmissionWindow - followDuration);
        await released.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.True(released.Task.IsCompleted);
        Assert.Single(measurements);
    }

    private sealed class DisposeSpy(Action onDispose) : IDisposable
    {
        public void Dispose() => onDispose();
    }

    [Fact]
    public async Task SourceCaptureAndCutover_RacePlacesFrameInExactlyOnePath()
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var admission = new ZLinkBoundedIngressAdmission(1, 64 * 1024);
            var state = new ZLinkActorRuntimeState("actor-1", sourceIngressAdmission: admission);
            var source = ActorRef("node-a", 1);
            var target = ActorRef("node-b", 2);
            state.BindNativeActorRef(source);
            state.Handoff.BeginCapture();
            using var body = Message.From(System.Text.Encoding.UTF8.GetBytes("race"));
            using var frame = Frame(body, source, "session-race");
            using var barrier = new Barrier(2);

            var capture = Task.Run(() =>
            {
                barrier.SignalAndWait();
                return state.Handoff.TryCapture(frame);
            });
            var cutover = Task.Run(() =>
            {
                barrier.SignalAndWait();
                return Cutover(state, 0, source, target);
            });

            var captured = await capture;
            var trailing = await cutover;
            Assert.Equal(
                ZLinkActorFrameRoute.MessageFollow,
                state.Handoff.ResolveFrameRoute(source, source, out _)
            );
            Assert.Equal(
                captured == ZLinkActorHandoffCaptureResult.Captured ? 1 : 0,
                trailing.Count
            );
            Assert.Equal((0, 0L), admission.Snapshot());
            state.Handoff.Reset();
            Assert.Equal((0, 0L), admission.Snapshot());
        }
    }

    [Fact]
    public async Task TargetFinalCaptureAndCompletion_RaceCannotSkipAFrame()
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var state = new ZLinkActorRuntimeState("actor-1");
            var handoffId = $"handoff-{iteration}";
            state.Handoff.Import(CommitRequest(handoffId, []), out _);
            Assert.Empty(state.Handoff.PrepareImportedReplay([]));
            var source = ActorRef("node-a", 1);
            using var body = Message.From(System.Text.Encoding.UTF8.GetBytes("race"));
            using var frame = Frame(body, source, "session-race");
            using var barrier = new Barrier(2);

            var capture = Task.Run(() =>
            {
                barrier.SignalAndWait();
                return state.Handoff.TryCapture(frame);
            });
            var completion = Task.Run(() =>
            {
                barrier.SignalAndWait();
                try
                {
                    state.Handoff.Complete(handoffId);
                    return true;
                }
                catch (InvalidOperationException)
                {
                    return false;
                }
            });

            var captured = await capture;
            var completed = await completion;
            var didCapture = captured == ZLinkActorHandoffCaptureResult.Captured;
            Assert.True(didCapture ^ completed);
            if (didCapture)
            {
                state.Handoff.AcknowledgeReplayedFrame();
                state.Handoff.Complete(handoffId);
            }
        }
    }

    [Fact]
    public void RequestHandoff_PreservesReplyRoutingFields()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Capture(
            state,
            "request",
            "request-session",
            ZlinkStreamMessageKind.Request,
            requestId: 42,
            flags: 7
        );

        var frames = state.Handoff.SnapshotFrames();
        _ = state.Handoff.AbortCapture();
        var restored = ZLinkActorHandoffFrames.Restore(ActorRef("node-b", 2), frames);
        try
        {
            Assert.Equal(1, restored.Count);
            var restoredFrame = restored[0];
            Assert.Equal((ulong)42, restoredFrame.RequestId);
            Assert.Equal((uint)7, restoredFrame.Flags);
            Assert.Equal("node-a", restoredFrame.ReplyActor.NodeRid.ToString());
            Assert.Equal((ulong)1, restoredFrame.ReplyActor.Generation);
            Assert.Equal("request-session", restoredFrame.SourceSessionRid.ToString());
            Assert.Equal(ZlinkStreamMessageKind.Request, restoredFrame.Header.Kind);
        }
        finally
        {
            restored.Dispose();
        }
    }

    [Fact]
    public async Task DuplicateImport_WaitsForTheOriginalPreparationResult()
    {
        var state = new ZLinkActorRuntimeState("actor-1");

        var commit = CommitRequest("handoff-1", []);
        Assert.True(state.Handoff.Import(commit, out var originalPreparation));
        Assert.False(state.Handoff.Import(commit, out var duplicatePreparation));
        Assert.Same(originalPreparation, duplicatePreparation);
        Assert.False(duplicatePreparation.IsCompleted);

        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));
        state.Handoff.MarkAuthorityCommitted("handoff-1", 2, 2);
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-1"));
        state.Handoff.CompleteJoinedNotification("handoff-1", reply);

        Assert.Same(reply, await duplicatePreparation);
    }

    [Fact]
    public async Task TargetAuthorityCommit_PrecedesJoinedNotification_AndRetryKeepsTheCommit()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var commit = CommitRequest("handoff-order", []);
        Assert.True(state.Handoff.Import(commit, out var preparation));

        Assert.False(state.Handoff.TryBeginJoinedNotification("handoff-order"));
        state.Handoff.MarkAuthorityCommitted("handoff-order", 7, 7);
        Assert.True(state.Handoff.IsAuthorityCommitted("handoff-order"));
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-order"));

        state.Handoff.RetryJoinedNotification("handoff-order");

        Assert.True(state.Handoff.IsAuthorityCommitted("handoff-order"));
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-order"));
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 7));
        state.Handoff.CompleteJoinedNotification("handoff-order", reply);

        Assert.Same(reply, await preparation);
    }

    [Fact]
    public async Task TargetAuthorityCommit_DoesNotReturnPreparationBeforeJoinedNotification()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        var commit = CommitRequest("handoff-commit-boundary", []);
        Assert.True(state.Handoff.Import(commit, out var preparation));

        state.Handoff.MarkAuthorityCommitted("handoff-commit-boundary", 7, 7);
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 7));
        Assert.False(preparation.IsCompleted);
        Assert.True(state.Handoff.IsAuthorityCommitted("handoff-commit-boundary"));
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-commit-boundary"));
        state.Handoff.CompleteJoinedNotification("handoff-commit-boundary", reply);

        Assert.Same(reply, await preparation);
    }

    [Fact]
    public async Task TargetJoinedFailure_CompletesThePreparationBarrier_ExactlyOnce()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        Assert.True(
            state.Handoff.Import(
                CommitRequest("handoff-failed-notification", []),
                out var preparation
            )
        );
        state.Handoff.MarkAuthorityCommitted("handoff-failed-notification", 7, 7);
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-failed-notification"));
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 7));

        Assert.True(state.Handoff.FailJoinedNotification("handoff-failed-notification", reply));
        Assert.False(state.Handoff.FailJoinedNotification("handoff-failed-notification", reply));
        Assert.Same(reply, await preparation);
    }

    [Fact]
    public void TargetAuthorityCommit_RejectsObjectGenerationChange()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        Assert.True(state.Handoff.Import(CommitRequest("handoff-generation", []), out _));

        var exception = Assert.Throws<ZLinkFrameworkException>(() =>
            state.Handoff.MarkAuthorityCommitted("handoff-generation", 7, 8)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, exception.Kind);
        Assert.False(state.Handoff.IsAuthorityCommitted("handoff-generation"));
    }

    [Fact]
    public void TargetReplay_PreservesAcceptedQueueArrivalOrder_AfterAuthorityCommit()
    {
        var initial = new[] { HandoffFrame(2, arrivalIndex: 0), HandoffFrame(1, arrivalIndex: 1) };
        var state = new ZLinkActorRuntimeState("actor-1");
        Assert.True(state.Handoff.Import(CommitRequest("handoff-queue", initial), out _));
        state.Handoff.MarkAuthorityCommitted("handoff-queue", 1, 1);
        Assert.True(state.Handoff.TryBeginJoinedNotification("handoff-queue"));
        state.Handoff.CompleteJoinedNotification(
            "handoff-queue",
            ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 1))
        );

        var replay = state.Handoff.PrepareImportedReplay([HandoffFrame(3, arrivalIndex: 2)]);

        Assert.Equal(new ulong[] { 2, 1, 3 }, replay.Select(static frame => frame.RequestId));
        Assert.Equal(new long[] { 0, 1, 2 }, replay.Select(static frame => frame.ArrivalIndex));
    }

    [Fact]
    public void BeginCapture_RejectsConcurrentTransactions_AndRetiresCompletedIdentity()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        state.Handoff.BeginCapture();
        Assert.Throws<InvalidOperationException>(state.Handoff.BeginCapture);
        _ = state.Handoff.AbortCapture();

        Assert.True(state.Handoff.Import(CommitRequest("handoff-arrive", []), out _));
        Assert.Empty(state.Handoff.PrepareImportedReplay([]));
        Assert.Empty(state.Handoff.SnapshotFinalReplay());
        state.Handoff.Complete("handoff-arrive");

        state.Handoff.BeginCapture();
        _ = state.Handoff.AbortCapture();
        Assert.True(state.Handoff.Import(CommitRequest("handoff-return", []), out _));
    }

    [Fact]
    public async Task PendingAdmission_IsCorrelatedByHandoffId_AndEnforcesItsDeadline()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var request = new ZLinkRemoteActorAdmissionRequest(
            "actor-1",
            "warrior",
            "source-spot",
            [],
            "application/json",
            [],
            "handoff-1",
            (time.GetUtcNow() + TimeSpan.FromSeconds(5)).ToUnixTimeMilliseconds()
        );
        var reply = new ZLinkRemoteActorAdmissionReply(
            true,
            "application/json",
            [],
            request.DeadlineUnixTimeMilliseconds
        );
        const string targetSpotId = "spot-1";

        await admissions.RegisterAsync(request, targetSpotId, reply);
        var stored = await admissions.TryGetReplyAsync(request, targetSpotId);
        Assert.NotNull(stored);
        Assert.Same(reply, stored);
        var wrongActorCommit = JoinRequest("other-actor");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.BeginCommitAsync(wrongActorCommit, targetSpotId).AsTask()
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions
                .BeginCommitAsync(JoinRequest("actor-1") with { SourceNodeRid = [9] }, targetSpotId)
                .AsTask()
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.BeginCommitAsync(JoinRequest("actor-1"), "spot-other").AsTask()
        );

        time.Advance(TimeSpan.FromSeconds(6));
        var timeout = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            admissions.BeginCommitAsync(JoinRequest("actor-1"), targetSpotId).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, timeout.Kind);
        Assert.Null(await admissions.TryGetReplyAsync(request, targetSpotId));

        ZLinkRemoteActorJoinRequest JoinRequest(string actorId) =>
            new(
                ActorId: actorId,
                ActorType: "warrior",
                HandoffId: "handoff-1",
                BoundSessionNodeRid: null,
                BoundSessionRid: null,
                RelocationContentType: "application/json",
                RelocationReference: "root-1",
                RelocationChecksumCrc32c: 7,
                RelocationAggregateId: Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
                RelocationAggregateGeneration: 1,
                RelocationInventoryDigest: new byte[32],
                RequestContentType: "application/json",
                Request: [],
                HandoffFrames: [],
                SourceSpotId: request.SourceSpotId,
                SourceNodeRid: request.SourceNodeRid,
                ActorGeneration: 1,
                ActorAuthorityOwnerGeneration: 1
            );
    }

    [Fact]
    public async Task PendingAdmission_ExpiresWhenDeadlinePassesBeforeTimerIsArmed()
    {
        var time = new ControllableTimeProvider();
        var expired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admissions = new ZLinkActorHandoffAdmissions(time, _ => expired.SetResult());
        var request = AdmissionRequest(time, "handoff-past-deadline");
        var reply = new ZLinkRemoteActorAdmissionReply(true, "application/json", []);

        await admissions.AdmitAsync(
            request,
            "spot-1",
            _ => ValueTask.FromResult(reply),
            CancellationToken.None,
            targetDiscarded: () =>
            {
                time.AdvanceMonotonic(TimeSpan.FromSeconds(6));
                return false;
            }
        );

        await expired.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Null(await admissions.TryGetReplyAsync(request, "spot-1"));
        await admissions.ResetGenerationAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PendingAdmission_DeadlineBeyondTimerLimit(bool passDeadlineOnFirstWake)
    {
        var time = new ControllableTimeProvider();
        var expired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admissions = new ZLinkActorHandoffAdmissions(time, _ => expired.SetResult());
        var timerLimit = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
        var finalDelay = TimeSpan.FromSeconds(5);
        var lifetime = timerLimit + finalDelay;
        var request = AdmissionRequest(time, "handoff-distant-deadline") with
        {
            DeadlineUnixTimeMilliseconds = (time.GetUtcNow() + lifetime).ToUnixTimeMilliseconds(),
        };
        var reply = new ZLinkRemoteActorAdmissionReply(true, "application/json", []);

        await admissions.RegisterAsync(request, "spot-1", reply);
        try
        {
            Assert.True(time.HasTimerDueIn(timerLimit));
            if (passDeadlineOnFirstWake)
            {
                time.AdvanceMonotonic(lifetime + TimeSpan.FromMilliseconds(1));
                await expired.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            else
            {
                var rearmed = time.WaitForNextTimerAsync(finalDelay);
                time.AdvanceMonotonic(timerLimit);
                await rearmed.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Same(reply, await admissions.TryGetReplyAsync(request, "spot-1"));
                Assert.False(expired.Task.IsCompleted);
            }
        }
        finally
        {
            await admissions.ResetGenerationAsync();
        }
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Null(await admissions.TryGetReplyAsync(request, "spot-1"));
    }

    [Fact]
    public async Task ConcurrentAdmission_RunsTheApplicationDecisionOnce()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var request = AdmissionRequest(time, "handoff-1");
        const string targetSpot = "spot-1";
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;

        async ValueTask<ZLinkRemoteActorAdmissionReply> Decide(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref calls);
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellationToken);
            return new ZLinkRemoteActorAdmissionReply(
                true,
                "application/json",
                [],
                request.DeadlineUnixTimeMilliseconds
            );
        }

        var first = admissions
            .AdmitAsync(request, targetSpot, Decide, CancellationToken.None)
            .AsTask();
        await entered.Task;
        var second = admissions
            .AdmitAsync(request, targetSpot, Decide, CancellationToken.None)
            .AsTask();
        release.TrySetResult();

        var replies = await Task.WhenAll(first, second);
        Assert.Equal(1, calls);
        Assert.Same(replies[0], replies[1]);
    }

    [Fact]
    public async Task CanonicalAdmission_Retry_Reuses_Decision_When_Local_Deadline_Changes()
    {
        var time = new ManualTimeProvider();
        var preparationTimeout = TimeSpan.FromSeconds(30);
        var admissions = new ZLinkActorHandoffAdmissions(
            time,
            preparationTimeout: preparationTimeout
        );
        var sourceNode = RoutingId.From("canonical-admission-source");
        var targetNode = RoutingId.From("canonical-admission-target");
        var canonical = new ZLinkCanonicalActorJoinAdmission(
            new ActorJoinRequest(
                Correlation: 91,
                new ActorRef("actor-1", 7, "mesh", sourceNode),
                ActorNodeGeneration: 11,
                ActorAuthorityOwnerGeneration: 13,
                ActorOwnerLeaseGeneration: 17,
                Entry: false,
                TargetSpotId: "spot-1",
                TargetSpotGeneration: 19,
                targetNode,
                TargetNodeGeneration: 23,
                TargetAuthorityOwnerGeneration: 29,
                TargetOwnerLeaseGeneration: 31
            )
        );
        var first = AdmissionRequest(time, "handoff-canonical-retry") with
        {
            DeadlineUnixTimeMilliseconds = (
                time.GetUtcNow() + preparationTimeout
            ).ToUnixTimeMilliseconds(),
            ActorGeneration = 7,
            ActorAuthorityOwnerGeneration = 13,
            PredictedPayloadBytes = 37,
            TargetSpotGeneration = 19,
            TargetSpotAuthorityOwnerGeneration = 41,
            Canonical = canonical,
        };
        var retryWhileAdmitting = first with
        {
            DeadlineUnixTimeMilliseconds = first.DeadlineUnixTimeMilliseconds + 5_000,
            Canonical = new ZLinkCanonicalActorJoinAdmission(canonical.Request),
        };
        var retryAfterTerminal = first with
        {
            DeadlineUnixTimeMilliseconds = first.DeadlineUnixTimeMilliseconds + 10_000,
            Canonical = new ZLinkCanonicalActorJoinAdmission(canonical.Request),
        };
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;

        async ValueTask<ZLinkRemoteActorAdmissionReply> Decide(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref calls);
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellationToken);
            return new ZLinkRemoteActorAdmissionReply(
                false,
                "application/json",
                "{\"reason\":\"ZoneMaintenance\"}"u8.ToArray(),
                first.DeadlineUnixTimeMilliseconds
            );
        }

        var initial = admissions
            .AdmitAsync(first, "spot-1", Decide, CancellationToken.None)
            .AsTask();
        await entered.Task;
        var concurrentRetry = admissions
            .AdmitAsync(retryWhileAdmitting, "spot-1", Decide, CancellationToken.None)
            .AsTask();
        release.TrySetResult();

        var concurrentReplies = await Task.WhenAll(initial, concurrentRetry);
        var memoized = await admissions.AdmitAsync(
            retryAfterTerminal,
            "spot-1",
            Decide,
            CancellationToken.None
        );

        Assert.Equal(1, calls);
        Assert.Same(concurrentReplies[0], concurrentReplies[1]);
        Assert.Same(concurrentReplies[0], memoized);
        Assert.Equal(first.DeadlineUnixTimeMilliseconds, memoized.DeadlineUnixTimeMilliseconds);
    }

    [Fact]
    public async Task ExpiredAdmission_DoesNotInvokeCallbackOrCreateReservation()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var request = AdmissionRequest(time, "handoff-expired-before-callback");
        var callbackCount = 0;
        time.Advance(TimeSpan.FromSeconds(6));

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            admissions
                .AdmitAsync(
                    request,
                    "target-spot",
                    _ =>
                    {
                        Interlocked.Increment(ref callbackCount);
                        return ValueTask.FromResult(
                            new ZLinkRemoteActorAdmissionReply(
                                true,
                                "application/json",
                                [],
                                request.DeadlineUnixTimeMilliseconds
                            )
                        );
                    },
                    CancellationToken.None
                )
                .AsTask()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(0, callbackCount);
        Assert.True((await admissions.SnapshotDrainAsync()).IsSafe);
    }

    [Fact]
    public async Task TargetReservationValidatesExactCommitIdentity()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var request = AdmissionRequest(time, "handoff-reserved") with
        {
            ActorGeneration = 1,
            ActorAuthorityOwnerGeneration = 1,
            PredictedPayloadBytes = 80,
            TargetSpotGeneration = 5,
            TargetSpotAuthorityOwnerGeneration = 3,
        };
        var reservation = new ZLinkActorRelocationReservation(
            "reservation-1",
            80,
            RoutingId.From("target-node"),
            7,
            5,
            2,
            3
        );
        const string target = "target-spot";

        _ = await admissions.AdmitAsync(
            request,
            target,
            _ =>
                ValueTask.FromResult(
                    ZLinkRemoteActorJoinPackets.CreateAdmissionReply(
                        true,
                        ZLinkMessage.Empty,
                        new ZLinkCodecRegistryBuilder(),
                        request.DeadlineUnixTimeMilliseconds,
                        reservation
                    )
                ),
            CancellationToken.None
        );
        var commit = CommitRequest(request.HandoffId, []) with
        {
            ReservationToken = reservation.Token,
            ReservedPayloadBytes = reservation.ReservedPayloadBytes,
            TargetNodeRid = reservation.TargetNodeRid.ToBytes().ToArray(),
            TargetNodeGeneration = reservation.TargetNodeGeneration,
            TargetSpotGeneration = reservation.TargetSpotGeneration,
            TargetAuthorityOwnerGeneration = reservation.TargetAuthorityOwnerGeneration,
            TargetSpotAuthorityOwnerGeneration = reservation.TargetSpotAuthorityOwnerGeneration,
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.BeginCommitAsync(commit with { ReservationToken = "other" }, target).AsTask()
        );
        await admissions.BeginCommitAsync(commit, target);

        await admissions.CompleteAsync(request.HandoffId);
        Assert.True((await admissions.SnapshotDrainAsync()).IsSafe);
    }

    [Fact]
    public async Task ValidAdmissionsAreNotRejectedAtTheFormerRelocationQuota()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        const string target = "target-spot";
        var requests = Enumerable
            .Range(0, 128)
            .Select(index =>
                AdmissionRequest(time, $"handoff-{index}") with
                {
                    ActorId = $"actor-{index}",
                }
            )
            .ToArray();

        var replies = await Task.WhenAll(
            requests.Select(request =>
                admissions
                    .AdmitAsync(
                        request,
                        target,
                        _ =>
                            ValueTask.FromResult(
                                new ZLinkRemoteActorAdmissionReply(
                                    true,
                                    "application/json",
                                    [],
                                    request.DeadlineUnixTimeMilliseconds
                                )
                            ),
                        CancellationToken.None
                    )
                    .AsTask()
            )
        );

        Assert.All(replies, static reply => Assert.True(reply.Accepted));
        Assert.False((await admissions.SnapshotDrainAsync()).IsSafe);
        foreach (var request in requests)
            await admissions.CompleteAsync(request.HandoffId);
        Assert.True((await admissions.SnapshotDrainAsync()).IsSafe);
    }

    [Fact]
    public async Task Drain_Waits_For_InProgress_And_Accepted_Handoff_Admission()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var request = AdmissionRequest(time, "handoff-drain");
        const string target = "target-spot";
        var decisionStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var decision = new TaskCompletionSource<ZLinkRemoteActorAdmissionReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var admission = admissions
            .AdmitAsync(
                request,
                target,
                _ =>
                {
                    decisionStarted.TrySetResult();
                    return new ValueTask<ZLinkRemoteActorAdmissionReply>(decision.Task);
                },
                CancellationToken.None
            )
            .AsTask();
        await decisionStarted.Task;
        var drainSafe = admissions.WaitUntilDrainSafeAsync(CancellationToken.None);
        Assert.False(drainSafe.IsCompleted);

        decision.SetResult(
            new ZLinkRemoteActorAdmissionReply(
                true,
                "application/json",
                [],
                request.DeadlineUnixTimeMilliseconds
            )
        );
        await admission;
        Assert.False(drainSafe.IsCompleted);

        await admissions.CompleteAsync(request.HandoffId);
        await drainSafe.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Accepted_handoff_without_prepare_drains_on_shutdown_or_expiry(bool shutdown)
    {
        var time = new ControllableTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var prewarm = new ZLinkActorJoinPrewarmRegistry();
        var request = AdmissionRequest(time, "handoff-without-prepare") with
        {
            ActorGeneration = 1,
        };
        const string target = "target-spot";
        var validity =
            DateTimeOffset.FromUnixTimeMilliseconds(request.DeadlineUnixTimeMilliseconds)
            - time.GetUtcNow();
        var parkedFailures = 0;

        await admissions.RegisterAsync(
            request,
            target,
            new ZLinkRemoteActorAdmissionReply(
                true,
                "application/json",
                [],
                request.DeadlineUnixTimeMilliseconds
            )
        );
        prewarm.Register(request.HandoffId, request.ActorId, request.ActorGeneration);
        Assert.Equal(
            ZLinkActorJoinPrewarmRegistry.IngressRoute.Parked,
            prewarm.ParkOrDeliver(
                request.ActorId,
                request.ActorGeneration,
                () =>
                    new ZLinkActorHandoffFrame(
                        ZLinkApplicationJobOrigin.Remote,
                        [],
                        0,
                        [],
                        [],
                        1,
                        0,
                        [],
                        [],
                        0
                    ),
                onFailed: () => parkedFailures++
            )
        );

        var drainSafe = admissions.WaitUntilDrainSafeAsync(CancellationToken.None);
        Assert.False((await admissions.SnapshotDrainAsync()).IsSafe);
        Assert.False(drainSafe.IsCompleted);
        Assert.True((await admissions.TryGetReplyAsync(request, target))?.Accepted);
        Assert.True(time.HasTimerDueIn(validity));

        try
        {
            if (shutdown)
            {
                var discardedHandoffs = await admissions.DiscardUnclaimedForShutdownAsync();
                foreach (var handoffId in discardedHandoffs)
                    prewarm.Release(handoffId);
                Assert.True((await admissions.SnapshotDrainAsync()).IsSafe);
                await drainSafe.WaitAsync(TimeSpan.FromSeconds(1));
                Assert.Null(await admissions.TryGetReplyAsync(request, target));
                Assert.True(prewarm.IsEmpty);
                Assert.Equal(1, parkedFailures);
            }

            time.Advance(validity);
            await drainSafe.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.True((await admissions.SnapshotDrainAsync()).IsSafe);
            Assert.Null(await admissions.TryGetReplyAsync(request, target));
        }
        finally
        {
            await admissions.ResetGenerationAsync();
            prewarm.Release(request.HandoffId);
        }

        Assert.Equal(1, parkedFailures);
    }

    [Fact]
    public async Task Drain_Rejects_New_Admission_But_Allows_An_Already_Accepted_Commit()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        var gate = new ZLinkDrainAdmissionGate();
        // The commit must reference the identity the target reserved and returned
        // in the admission reply (reservation token, target node, actor
        // generations); align the request, reply, and commit so this drain test
        // exercises a spec-valid admission->commit.
        var request = AdmissionRequest(time, "handoff-accepted-before-drain") with
        {
            ActorGeneration = 1,
            ActorAuthorityOwnerGeneration = 1,
        };
        const string target = "target-spot";

        Assert.True(gate.TryEnterActorAdmission(out var admissionLease));
        var reply = await admissions.AdmitAsync(
            request,
            target,
            _ =>
                ValueTask.FromResult(
                    new ZLinkRemoteActorAdmissionReply(
                        true,
                        "application/json",
                        [],
                        request.DeadlineUnixTimeMilliseconds,
                        "handoff-reservation-token",
                        0,
                        new byte[] { 9 }
                    )
                ),
            CancellationToken.None
        );
        admissionLease.Dispose();
        Assert.True(reply.Accepted);

        Assert.True(gate.BeginDrain());
        Assert.False(gate.TryEnterActorAdmission(out var rejectedAdmission));
        rejectedAdmission.Dispose();

        var commit = CommitRequest(request.HandoffId, []) with
        {
            ReservationToken = "handoff-reservation-token",
            TargetNodeRid = new byte[] { 9 },
        };
        await admissions.BeginCommitAsync(commit, target);
        await admissions.CompleteAsync(request.HandoffId);

        await admissions
            .WaitUntilDrainSafeAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task TerminalHandoffOutcome_SurvivesAdmissionCleanup_AndRejectsChangedRetry()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        var request = CommitRequest("handoff-1", []);
        const string targetSpot = "spot-1";
        var reply = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));

        await admissions.RecordJoinOutcomeAsync(request, targetSpot, reply);
        await admissions.AbortAsync(request.HandoffId);

        var stored = await admissions.TryGetJoinOutcomeAsync(request, targetSpot);
        Assert.NotNull(stored);
        Assert.Same(reply, stored);
        var terminalCompletion = admissions.WaitForTerminalCompletionAsync(
            request,
            targetSpot,
            CancellationToken.None
        );
        Assert.False(terminalCompletion.IsCompleted);
        Assert.Null(
            await admissions.TryGetJoinOutcomeAsync(
                request with
                {
                    RelocationReference = "changed-root",
                },
                targetSpot
            )
        );
        var completion = new ZLinkRemoteActorHandoffCompletionRequest(
            request.ActorId,
            request.HandoffId,
            request.SourceSpotId,
            request.SourceNodeRid,
            targetSpot,
            []
        );
        Assert.True(await admissions.TryBeginCompletionAsync(completion, targetSpot));
        await admissions.CancelCompletionAsync(completion, targetSpot);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions
                .TryBeginCompletionAsync(
                    completion with
                    {
                        Frames =
                        [
                            new ZLinkActorHandoffFrame(
                                Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                                [],
                                0,
                                [],
                                [],
                                1,
                                0,
                                [],
                                [],
                                0
                            ),
                        ],
                    },
                    targetSpot
                )
                .AsTask()
        );
        Assert.True(await admissions.TryBeginCompletionAsync(completion, targetSpot));
        await admissions.RecordCompletionAsync(completion, targetSpot);
        await terminalCompletion.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(await admissions.TryBeginCompletionAsync(completion, targetSpot));
        // A completion this target no longer honors is terminal for the
        // source's reconciliation (RequestRejected), never retried.
        var changedTarget = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            admissions
                .TryBeginCompletionAsync(
                    completion with
                    {
                        TargetSpotId = "spot-other",
                    },
                    targetSpot
                )
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, changedTarget.Kind);
    }

    [Fact]
    public async Task ActorHandoffAdmissions_TryStartCompletionAsync_DistinguishesStatesAndRejectsMismatchedRetries()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        const string targetSpot = "spot-1";
        var request = CommitRequest("handoff-start-states", []);
        var accepted = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));
        await admissions.RecordJoinOutcomeAsync(request, targetSpot, accepted);

        var completion = new ZLinkRemoteActorHandoffCompletionRequest(
            request.ActorId,
            request.HandoffId,
            request.SourceSpotId,
            request.SourceNodeRid,
            targetSpot,
            [],
            OperationIdHigh: 11,
            OperationIdLow: 22,
            CompletionRequested: true,
            ReplyContentType: "application/json",
            Reply: [1]
        );
        var mismatchedFrames = completion with
        {
            Frames =
            [
                new ZLinkActorHandoffFrame(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    [],
                    0,
                    [],
                    [],
                    1,
                    0,
                    [],
                    [],
                    0
                ),
            ],
        };
        var mismatchedOperation = completion with { OperationIdLow = 99 };

        Assert.Equal(
            ZLinkActorCompletionStart.Started,
            await admissions.TryStartCompletionAsync(completion, targetSpot)
        );
        Assert.Equal(
            ZLinkActorCompletionStart.AlreadyInProgress,
            await admissions.TryStartCompletionAsync(completion, targetSpot)
        );
        var inProgressError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryBeginCompletionAsync(completion, targetSpot).AsTask()
        );
        Assert.Contains("already in progress", inProgressError.Message, StringComparison.Ordinal);
        var inProgressFrameError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryStartCompletionAsync(mismatchedFrames, targetSpot).AsTask()
        );
        Assert.Contains(
            "different frame data",
            inProgressFrameError.Message,
            StringComparison.Ordinal
        );
        var inProgressLegacyFrameError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryBeginCompletionAsync(mismatchedFrames, targetSpot).AsTask()
        );
        Assert.Contains(
            "different frame data",
            inProgressLegacyFrameError.Message,
            StringComparison.Ordinal
        );
        var inProgressOperationError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryStartCompletionAsync(mismatchedOperation, targetSpot).AsTask()
        );
        Assert.Contains(
            "different frame data",
            inProgressOperationError.Message,
            StringComparison.Ordinal
        );

        await admissions.RecordCompletionAsync(completion, targetSpot);

        Assert.Equal(
            ZLinkActorCompletionStart.AlreadyCompleted,
            await admissions.TryStartCompletionAsync(completion, targetSpot)
        );
        Assert.False(await admissions.TryBeginCompletionAsync(completion, targetSpot));
        var completedFrameError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryStartCompletionAsync(mismatchedFrames, targetSpot).AsTask()
        );
        Assert.Contains(
            "different frame data",
            completedFrameError.Message,
            StringComparison.Ordinal
        );
        var completedOperationError = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            admissions.TryStartCompletionAsync(mismatchedOperation, targetSpot).AsTask()
        );
        Assert.Contains(
            "different frame data",
            completedOperationError.Message,
            StringComparison.Ordinal
        );
    }

    [Fact]
    public async Task TerminalHandoffOutcome_MatchesRawWireRetry_AfterDurableFramesWereEnriched()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        var raw = CommitRequest("handoff-durable-retry", []) with
        {
            ReservationToken = "reservation-1",
            TargetNodeRid = [9],
            TargetNodeGeneration = 11,
            TargetSpotGeneration = 13,
            TargetAuthorityOwnerGeneration = 17,
            TargetSpotAuthorityOwnerGeneration = 19,
        };
        var enriched = raw with
        {
            HandoffFrames =
            [
                new ZLinkActorHandoffFrame(
                    Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
                    [],
                    0,
                    [],
                    [],
                    1,
                    0,
                    [],
                    [],
                    0
                ),
            ],
        };
        const string targetSpot = "spot-1";
        var accepted = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));

        await admissions.RecordJoinOutcomeAsync(enriched, targetSpot, accepted);
        await admissions.AbortAsync(raw.HandoffId);

        var recorded = await admissions.TryGetJoinOutcomeAsync(raw, targetSpot);
        Assert.NotNull(recorded);
        Assert.Same(accepted, recorded);
        Assert.Null(
            await admissions.TryGetJoinOutcomeAsync(
                raw with
                {
                    RelocationChecksumCrc32c = raw.RelocationChecksumCrc32c + 1,
                },
                targetSpot
            )
        );
        Assert.Null(
            await admissions.TryGetJoinOutcomeAsync(
                raw with
                {
                    ReservationToken = "reservation-2",
                },
                targetSpot
            )
        );
        Assert.Null(
            await admissions.TryGetJoinOutcomeAsync(
                raw with
                {
                    TargetNodeGeneration = raw.TargetNodeGeneration + 1,
                },
                targetSpot
            )
        );
    }

    [Fact]
    public async Task HandoffCompletion_RejectsAChangedBoundSessionRoute()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        const string targetSpot = "spot-1";
        var request = CommitRequest("handoff-bound-session", []) with
        {
            BoundSessionNodeRid = RoutingId.From("session-node").ToBytes().ToArray(),
            BoundSessionRid = RoutingId.From("session").ToBytes().ToArray(),
            BoundSessionBindingToken = "binding-token",
            BoundSessionBindingGeneration = 7,
            BoundSessionObjectGeneration = 11,
            BoundSessionAuthorityOwnerGeneration = 13,
            BoundSessionMeshName = "mesh-b",
            BoundSessionTargetNodeGeneration = 17,
            BoundSessionOwnerLeaseGeneration = 19,
            BoundSessionOwnerNodeGeneration = 23,
            BoundSessionAcceptedHighWater = 29,
        };
        await admissions.RecordJoinOutcomeAsync(
            request,
            targetSpot,
            ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2))
        );
        var completion = new ZLinkRemoteActorHandoffCompletionRequest(
            request.ActorId,
            request.HandoffId,
            request.SourceSpotId,
            request.SourceNodeRid,
            targetSpot,
            [],
            BoundSessionNodeRid: request.BoundSessionNodeRid,
            BoundSessionRid: request.BoundSessionRid,
            BoundSessionBindingToken: request.BoundSessionBindingToken,
            BoundSessionBindingGeneration: request.BoundSessionBindingGeneration,
            BoundSessionObjectGeneration: request.BoundSessionObjectGeneration,
            BoundSessionAuthorityOwnerGeneration: request.BoundSessionAuthorityOwnerGeneration,
            BoundSessionMeshName: request.BoundSessionMeshName,
            BoundSessionTargetNodeGeneration: request.BoundSessionTargetNodeGeneration,
            BoundSessionOwnerLeaseGeneration: request.BoundSessionOwnerLeaseGeneration,
            BoundSessionOwnerNodeGeneration: request.BoundSessionOwnerNodeGeneration,
            BoundSessionAcceptedHighWater: request.BoundSessionAcceptedHighWater
        );

        Assert.True(
            await ZLinkFrameworkRuntime.TryBeginRouterActorHandoffCompletionAsync(
                admissions,
                completion,
                targetSpot
            )
        );
        await admissions.CancelCompletionAsync(completion, targetSpot);
        var changedRoute = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime
                .TryBeginRouterActorHandoffCompletionAsync(
                    admissions,
                    completion with
                    {
                        BoundSessionOwnerLeaseGeneration = 31,
                    },
                    targetSpot
                )
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, changedRoute.Kind);

        // Canonical completion gets its Session binding from the relocation stream.
        Assert.True(
            await admissions.TryBeginCompletionAsync(
                completion with
                {
                    BoundSessionOwnerLeaseGeneration = 31,
                },
                targetSpot
            )
        );
    }

    [Fact]
    public async Task ActiveTerminalOutcomes_AreNotEvictedByTheCompletedResultCapacity()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        const string targetSpot = "spot-1";
        var first = CommitRequest("handoff-0", []);
        for (var index = 0; index < 1025; index++)
        {
            var request = CommitRequest($"handoff-{index}", []);
            await admissions.RecordJoinOutcomeAsync(
                request,
                targetSpot,
                ZLinkRemoteActorJoinPackets.CreateJoinReply(
                    true,
                    ActorRef("node-b", (ulong)index + 1)
                )
            );
        }

        Assert.NotNull(await admissions.TryGetJoinOutcomeAsync(first, targetSpot));
    }

    [Fact]
    public async Task PreparedCommit_ExpiresToRejectedOutcome_AndRejectsLateCompletion()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        const string targetSpot = "spot-1";
        var request = CommitRequest("handoff-expiring", []);
        var accepted = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));
        var rejected = ZLinkRemoteActorJoinPackets.CreateJoinReply(false, ActorRef("rejected", 0));
        await admissions.RecordJoinOutcomeAsync(
            request,
            targetSpot,
            accepted,
            TimeSpan.FromSeconds(5)
        );

        time.Advance(TimeSpan.FromSeconds(5));

        Assert.True(await admissions.TryExpirePreparedCommitAsync(request, targetSpot, rejected));
        var outcome = await admissions.TryGetJoinOutcomeAsync(request, targetSpot);
        Assert.NotNull(outcome);
        Assert.False(outcome.Accepted);
        var completion = new ZLinkRemoteActorHandoffCompletionRequest(
            request.ActorId,
            request.HandoffId,
            request.SourceSpotId,
            request.SourceNodeRid,
            targetSpot,
            []
        );
        // A completion the target no longer honors is terminal for the
        // source's reconciliation (RequestRejected), never retried.
        var lateCompletion = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            admissions.TryBeginCompletionAsync(completion, targetSpot).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, lateCompletion.Kind);
    }

    [Fact]
    public async Task PreparedAcceptance_CanBeAtomicallyCompensatedToRejection()
    {
        var admissions = new ZLinkActorHandoffAdmissions();
        const string targetSpot = "spot-1";
        var request = CommitRequest("handoff-compensated", []);
        var accepted = ZLinkRemoteActorJoinPackets.CreateJoinReply(true, ActorRef("node-b", 2));
        var rejected = ZLinkRemoteActorJoinPackets.CreateJoinReply(false, ActorRef("rejected", 0));

        await admissions.RecordJoinOutcomeAsync(
            request,
            targetSpot,
            accepted,
            TimeSpan.FromSeconds(5)
        );
        await admissions.RejectPreparedJoinOutcomeAsync(request, targetSpot, rejected);

        var outcome = await admissions.TryGetJoinOutcomeAsync(request, targetSpot);
        Assert.NotNull(outcome);
        Assert.False(outcome.Accepted);
    }

    [Fact]
    public async Task ExpiredAdmission_IsAtomicallyReplacedByTheNewDecision()
    {
        var time = new ManualTimeProvider();
        var admissions = new ZLinkActorHandoffAdmissions(time);
        const string targetSpot = "spot-1";
        var expired = AdmissionRequest(time, "handoff-1");
        await admissions.RegisterAsync(
            expired,
            targetSpot,
            new ZLinkRemoteActorAdmissionReply(
                true,
                "application/json",
                [1],
                expired.DeadlineUnixTimeMilliseconds
            )
        );
        time.Advance(TimeSpan.FromSeconds(6));
        var replacement = AdmissionRequest(time, "handoff-1");
        var calls = 0;

        var reply = await admissions.AdmitAsync(
            replacement,
            targetSpot,
            _ =>
            {
                calls++;
                return ValueTask.FromResult(
                    new ZLinkRemoteActorAdmissionReply(
                        true,
                        "application/json",
                        [2],
                        replacement.DeadlineUnixTimeMilliseconds
                    )
                );
            },
            CancellationToken.None
        );

        Assert.Equal(1, calls);
        Assert.Equal([2], reply.Reply);
        var stored = await admissions.TryGetReplyAsync(replacement, targetSpot);
        Assert.NotNull(stored);
        Assert.Same(reply, stored);
    }

    private static void Capture(
        ZLinkActorRuntimeState state,
        string bodyText,
        string sessionRid,
        ZlinkStreamMessageKind kind = ZlinkStreamMessageKind.Send,
        ulong requestId = 1,
        uint flags = 0
    )
    {
        using var body = Message.From(System.Text.Encoding.UTF8.GetBytes(bodyText));
        using var frame = Frame(body, ActorRef("node-a", 1), sessionRid, kind, requestId, flags);

        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, state.Handoff.TryCapture(frame));
    }

    private static ZLinkSpotActorFrame Frame(
        Message body,
        ZLinkBackendActorRef actor,
        string sessionRid,
        ZlinkStreamMessageKind kind = ZlinkStreamMessageKind.Send,
        ulong requestId = 1,
        uint flags = 0
    )
    {
        var sourceNodeRid = RoutingId.From("session-node");
        const ulong sourceNodeGeneration = 7;
        var frame = new ZLinkSpotActorFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            actor,
            actor,
            sourceNodeRid,
            RoutingId.From(sessionRid),
            requestId,
            flags,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(11, requestId),
                MessageFollowHopCount: 1,
                TargetNodeGeneration: 13,
                AuthorityOwnerGeneration: 17,
                OwnerLeaseGeneration: 19,
                ReplyRequestId: requestId,
                ReplyFlags: flags
            ),
            new ZlinkStreamHeader(
                kind,
                ZlinkStreamCodec.Raw,
                kind == ZlinkStreamMessageKind.Request
                    ? ZlinkStreamHeaderFlags.HasRequestSeq
                    : ZlinkStreamHeaderFlags.None,
                kind == ZlinkStreamMessageKind.Request ? new ZlinkStreamRequestSeq(42) : null,
                "Packet",
                ZlinkStreamMetadata.Empty
            ),
            Message.From(body.AsReadOnlySpan()),
            sourceNodeGeneration,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "actor-handoff-source",
                23,
                sourceNodeRid,
                sourceNodeGeneration
            )
        );
        if (kind == ZlinkStreamMessageKind.Request)
            frame.BindRelocationReplyRoute(requestId);
        return frame;
    }

    private static string DecodeBody(ZLinkActorHandoffFrame frame) =>
        System.Text.Encoding.UTF8.GetString(frame.Body);

    private static ZLinkActorHandoffFrame HandoffFrame(ulong requestId, long arrivalIndex) =>
        new(ZLinkApplicationJobOrigin.Remote, [], 0, [], [], requestId, 0, [], [], arrivalIndex);

    private static ZlinkStreamHeader Header(string packetName) =>
        new(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            packetName,
            ZlinkStreamMetadata.Empty
        );

    private static ZLinkBackendActorRef ActorRef(string nodeRid, ulong generation) =>
        new(RoutingId.From(nodeRid), "actor-1", generation);

    private static IReadOnlyList<ZLinkActorHandoffFrame> Cutover(
        ZLinkActorRuntimeState state,
        int committedFrameCount,
        ZLinkBackendActorRef source,
        ZLinkBackendActorRef target,
        TimeSpan? duration = null,
        TimeSpan retransmissionWindow = default
    ) =>
        state.Handoff.CutoverCaptureToMessageFollow(
            committedFrameCount,
            source,
            target,
            "mesh-a",
            sourceNodeGeneration: 1,
            targetNodeGeneration: 1,
            sourceAuthorityOwnerGeneration: 1,
            targetAuthorityOwnerGeneration: 2,
            sourceOwnerLeaseGeneration: 1,
            targetOwnerLeaseGeneration: 2,
            duration: duration ?? TimeSpan.FromSeconds(1),
            retransmissionWindow: retransmissionWindow
        );

    internal static ZLinkRemoteActorJoinRequest CommitRequest(
        string handoffId,
        IReadOnlyList<ZLinkActorHandoffFrame> frames
    ) =>
        new(
            "actor-1",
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
            frames,
            "source-spot",
            [2],
            1,
            1
        );

    private static ZLinkRemoteActorAdmissionRequest AdmissionRequest(
        TimeProvider timeProvider,
        string handoffId
    ) =>
        new(
            "actor-1",
            "warrior",
            "source-spot",
            [2],
            "application/json",
            [],
            handoffId,
            (timeProvider.GetUtcNow() + TimeSpan.FromSeconds(5)).ToUnixTimeMilliseconds()
        );
}
