using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

// Spot messaging §9: an Instance intent request that a closing owner refuses before its queue
// admits it resolves the authority again and runs exactly once in the next incarnation.
public sealed partial class SpotCloseConformanceTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_after_native_release_runs_once_in_the_next_incarnation(
        bool idle
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: idle ? TimeSpan.FromMilliseconds(20) : null
        );
        var spotId = $"native-released-{Guid.NewGuid():N}";
        var (disposing, release) = (Signal(), Signal());
        host.State.OnScopeDisposing = () =>
        {
            disposing.TrySetResult();
            return release.Task;
        };
        host.State.HandlerMode = idle ? null : "closeAndReturn";
        try
        {
            var first = await host.RequestInstanceAsync(spotId);
            await disposing.Task.WaitAsync(Wait);
            host.State.HandlerMode = null;

            var reply = await RequestAcrossAsync(host, spotId, "after", release);

            AssertRanOnceInNextIncarnation(host, first, reply, "after");
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_during_reincarnation_runs_once_after_the_retained_intent()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"reincarnating-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        host.State.HandlerMode = "closeAndReturn";
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        host.State.HandlerMode = null;
        var closing = await InstanceActivationAsync(host, spotId, first.Generation);
        var retained = host.RequestInstanceAsync(spotId, "retained");
        await ObserveOwnerAcceptanceAsync(closing).WaitAsync(Wait);
        host.Store.HoldNextPutFor = spotId;
        try
        {
            host.State.ReleaseOnClosing.TrySetResult();
            await host.Store.PutHeld.Task.WaitAsync(Wait);

            var reply = await RequestAcrossAsync(host, spotId, "late", host.Store.ReleasePut);

            Assert.Equal((await retained.WaitAsync(Wait)).Generation, reply.Generation);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.Equal(["initial", "retained", "late"], host.State.InstanceHandlerMarkers);
        }
        finally
        {
            host.Store.ReleasePut.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_after_the_release_decision_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"releasing-{Guid.NewGuid():N}";
        host.Store.HoldAuthorityDeleteFor = spotId;
        host.State.HandlerMode = "closeAndReturn";
        try
        {
            var first = await host.RequestInstanceAsync(spotId);
            await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
            host.State.HandlerMode = null;

            var reply = await RequestAcrossAsync(
                host,
                spotId,
                "after",
                host.Store.ReleaseAuthorityDelete
            );

            AssertRanOnceInNextIncarnation(host, first, reply, "after");
        }
        finally
        {
            host.Store.ReleaseAuthorityDelete.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_resolved_before_Close_ends_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"resolved-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var encoding = Signal();
        using var release = new ManualResetEventSlim();
        var pending = Task.Run(() =>
            host.RequestInstanceAsync(
                spotId,
                new SpotCloseProbeRequest("resolved")
                {
                    OnEncoding = () =>
                    {
                        encoding.TrySetResult();
                        Assert.True(release.Wait(Wait));
                    },
                }
            )
        );
        try
        {
            await encoding.Task.WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            release.Set();
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnceInNextIncarnation(host, first, reply, "resolved");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_dispatched_after_Close_ends_runs_once_in_the_next_incarnation(
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"dispatched-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var gate = HoldRequestSource(host);
        var pending = (peer ?? host).RequestInstanceAsync(spotId, "dispatched");
        try
        {
            // The mailbox gave the request to the dispatch pump, which has not found its Spot yet.
            await gate.Entered.Task.WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            gate.Release.TrySetResult();
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnceInNextIncarnation(host, first, reply, "dispatched");
    }

    // The one-way send is ahead of the request in the mailbox of the Spot that left.
    [Fact]
    public async Task Instance_intent_behind_a_send_to_a_closed_Spot_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"behind-send-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var gate = HoldRequestSource(host);
        Task<SpotCloseInstanceReply> pending;
        try
        {
            await host.SendInstanceAsync(spotId, "lost");
            await gate.Entered.Task.WaitAsync(Wait);
            pending = host.RequestInstanceAsync(spotId, "behind");
            // The mailbox holds both records before the Spot leaves.
            await ObserveQueuedRecordsAsync(host, 2).WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, first.Generation);
        }
        finally
        {
            gate.Release.TrySetResult();
        }

        var reply = await pending.WaitAsync(Wait);

        AssertRanOnceInNextIncarnation(host, first, reply, "behind");
    }

    [Theory]
    [InlineData(false, false, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData(true, false, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData(false, true, ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData(true, true, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task Request_without_intent_dispatched_after_Close_ends_gets_its_result(
        bool remote,
        bool draining,
        ZLinkFrameworkErrorKind expected
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"no-intent-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;

        var result = await DispatchAcrossCloseAsync(
            host,
            spotId,
            first.Generation,
            () => (peer ?? host).RequestAsync(spotId),
            draining
        );

        Assert.Equal(expected, Assert.IsType<ZLinkFrameworkException>(result).Kind);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_left_at_a_closed_Spot_of_a_draining_host_is_ShuttingDown(
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"draining-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        await using var peer = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            DispatchAcrossCloseAsync(
                host,
                spotId,
                first.Generation,
                () => (peer ?? host).RequestInstanceAsync(spotId, "draining"),
                draining: true
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
    }

    [Theory]
    [InlineData(nameof(MeshRecordKind.SpotSend))]
    [InlineData(nameof(MeshRecordKind.SpotMulticast))]
    [InlineData(nameof(MeshRecordKind.SpotControl))]
    [InlineData(nameof(MeshRecordKind.ActorSend))]
    public async Task Record_ahead_of_a_request_does_not_give_a_closed_Spot_an_owner(string ahead)
    {
        await using var pump = StartPump(out var mailbox);
        var answer = new Answer();
        var resources = Enumerable.Range(0, 3).Select(static _ => new Resource()).ToArray();

        mailbox.Deliver([
            .. resources.Select(resource => new MailboxRecord(
                Record(Enum.Parse<MeshRecordKind>(ahead)),
                Resource: resource
            )),
            new MailboxRecord(
                Record(MeshRecordKind.SpotRequest, answer.Terminal, instanceIntent: true)
            ),
        ]);

        Assert.Equal(
            (RequestResult.Conflict, (uint)Pb.FrameworkErrorCode.SpotMoving),
            await answer.Only()
        );
        foreach (var resource in resources)
            await resource.Released.Task.WaitAsync(Wait);
        // Only an owner registers, so the next one finds no record of the Spot that left.
        var next = pump.RegisterSpot(MailboxSource.SpotId);
        Assert.Empty(next.Routes);
        Assert.Empty(next.Subscriptions);
        Assert.Empty(next.ActorJoins);
        Assert.Empty(next.Lifecycles);
    }

    [Theory]
    [InlineData(nameof(MeshRecordKind.SpotRequest), true, false)]
    [InlineData(nameof(MeshRecordKind.SpotRequest), false, false)]
    [InlineData(nameof(MeshRecordKind.ActorRequest), false, false)]
    [InlineData(nameof(MeshRecordKind.SpotControl), false, false)]
    [InlineData(nameof(MeshRecordKind.SpotRequest), true, true)]
    [InlineData(nameof(MeshRecordKind.SpotRequest), false, true)]
    [InlineData(nameof(MeshRecordKind.ActorRequest), false, true)]
    [InlineData(nameof(MeshRecordKind.SpotControl), false, true)]
    public async Task Request_to_a_Spot_without_an_owner_is_answered(
        string kind,
        bool instanceIntent,
        bool draining
    )
    {
        await using var pump = StartPump(out var mailbox);
        pump.SetShutdownDrainGate(() => draining);
        var answer = new Answer();

        mailbox.Deliver([
            new MailboxRecord(
                Record(Enum.Parse<MeshRecordKind>(kind), answer.Terminal, instanceIntent)
            ),
        ]);

        Assert.Equal(
            UnownedAnswer(instanceIntent, draining, kind == nameof(MeshRecordKind.ActorRequest)),
            await answer.Only()
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Actor_work_at_a_Spot_without_an_owner_ends_at_its_local_caller(bool join)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, SpotCloseHost.MeshName);
        node.SetRoutingId(RoutingId.From("unowned"));
        var completions = new ZLinkMeshCompletionTable();
        await using var pump = new ZLinkMeshDispatchPump(node, completions);
        var actor = node.CreateActor("unowned-actor");
        var target = node.GetOrCreateSpot("target", out _);
        using var payload = Message.From("payload");
        MeshOperationId operation;
        if (join)
            operation = node.JoinSpot(
                actor,
                node.RoutingId,
                "target",
                target.LifecycleGeneration,
                [payload],
                Wait
            );
        else
            Assert.Equal(
                SubmitResult.Ok,
                node.RequestToActor(actor, [payload], out operation, Wait)
            );
        var completed = new TaskCompletionSource<(RequestResult, uint)>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        completions.Register(
            operation,
            (record, _) =>
                completed.TrySetResult(
                    ((RequestResult)record.TerminalResult, (uint)record.FailureErrno)
                )
        );

        pump.EnsureStarted();

        // The request ends before the deadline of its operation, which is the same bound.
        Assert.Equal(
            UnownedAnswer(false, false, actor: !join),
            await completed.Task.WaitAsync(Wait)
        );
    }

    // The Actor that owned the mailbox is gone, so its record names no Spot at all.
    [Fact]
    public async Task Request_that_names_no_Spot_is_answered_with_the_records_behind_it()
    {
        await using var pump = StartPump(out var mailbox, ownerSpotId: string.Empty);
        Answer[] answers = [new(), new()];

        mailbox.Deliver([
            .. answers.Select(static answer => new MailboxRecord(
                Record(MeshRecordKind.ActorRequest, answer.Terminal, sourceSpotId: string.Empty)
            )),
        ]);

        foreach (var answer in answers)
            Assert.Equal(UnownedAnswer(false, false, actor: true), await answer.Only());
    }

    // A new Spot registers before its handler. Its requests wait for that handler.
    [Fact]
    public async Task Request_to_a_Spot_that_is_still_preparing_waits_for_its_handler()
    {
        await using var pump = StartPump(out var mailbox);
        pump.SetNodeRouteHandler(
            static (_, _) => ValueTask.CompletedTask,
            new ZLinkRuntimeTaskRunner(new AuditRuntimeFailureReporter(), CancellationToken.None)
        );
        var state = pump.RegisterSpot(MailboxSource.SpotId);
        var answer = new Answer();
        var behind = new Resource();
        mailbox.Deliver([
            new MailboxRecord(
                Record(MeshRecordKind.SpotRequest, answer.Terminal, instanceIntent: true)
            ),
            // The pump has finished the request when it releases this one.
            new MailboxRecord(Record(MeshRecordKind.ActorSend), Resource: behind),
        ]);
        await behind.Released.Task.WaitAsync(Wait);
        Assert.Empty(answer.Terminals);

        var handled = Signal();
        pump.SetDispatchHandler(
            MailboxSource.SpotId,
            _ =>
            {
                while (state.Routes.TryDequeue(out var route))
                    using (route)
                        handled.TrySetResult();
                return (ValueTask.CompletedTask, null);
            }
        );

        await handled.Task.WaitAsync(Wait);
        Assert.Empty(answer.Terminals);
    }

    // The pump found the Spot, and the Spot left before the pump queued the record.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Record_queued_after_its_Spot_left_is_ended(bool request)
    {
        await using var pump = StartPump(out var mailbox);
        var state = pump.RegisterSpot(MailboxSource.SpotId);
        var answer = new Answer();
        var resource = new Resource();
        using var parts = new GatedParts();
        mailbox.Deliver([
            new MailboxRecord(
                request
                    ? Record(MeshRecordKind.SpotRequest, answer.Terminal, instanceIntent: true)
                    : Record(MeshRecordKind.SpotSend),
                parts,
                resource
            ),
        ]);
        await parts.Entered.Task.WaitAsync(Wait);

        await pump.UnregisterSpotAsync(MailboxSource.SpotId, state).AsTask().WaitAsync(Wait);
        Assert.Empty(answer.Terminals);
        parts.Release.Set();

        await resource.Released.Task.WaitAsync(Wait);
        if (request)
            Assert.Equal(UnownedAnswer(true, false), await answer.Only());
        Assert.Empty(state.Routes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Unregistering_a_Spot_answers_the_requests_no_queue_took(
        bool ownerAttached,
        bool draining
    )
    {
        await using var pump = StartPump(out _);
        pump.SetShutdownDrainGate(() => draining);
        var state = pump.RegisterSpot(MailboxSource.SpotId);
        if (ownerAttached)
            state.DispatchHandler = static _ => (ValueTask.CompletedTask, null);
        Answer[] answers = [new(), new(), new()];
        var resource = new Resource();
        state.Routes.Enqueue(Route(answers[0], instanceIntent: true));
        state.Routes.Enqueue(Route(answers[1], instanceIntent: false));
        state.Routes.Enqueue(new([], null, null, null, null, payloadOwner: resource));
        state.ActorJoins.Enqueue(
            new ZLinkMeshActorJoinRequest(
                new(RoutingId.From("source"), "joining", 1),
                new(RoutingId.From("source"), "joining", 1),
                RoutingId.From("source"),
                MailboxSource.SpotId,
                0,
                Message.From("join"),
                [],
                Record(MeshRecordKind.SpotControl, answers[2].Terminal),
                null
            )
        );

        await pump.UnregisterSpotAsync(MailboxSource.SpotId, state);

        Assert.Equal(UnownedAnswer(true, draining), await answers[0].Only());
        Assert.Equal(UnownedAnswer(false, draining), await answers[1].Only());
        Assert.Equal(UnownedAnswer(false, draining), await answers[2].Only());
        Assert.True(resource.Released.Task.IsCompleted);
        Assert.Empty(state.Routes);
        Assert.Empty(state.ActorJoins);
    }

    [Fact]
    public async Task Unregistering_a_Spot_reports_each_failure_of_its_owner_and_answers_the_rest()
    {
        await using var pump = StartPump(out _);
        var state = pump.RegisterSpot(MailboxSource.SpotId);
        var (closed, other) = (new ObjectDisposedException("resource"), new IOException("other"));
        state.DispatchHandler = _ =>
            (ValueTask.FromException(other), _ => ValueTask.FromException(closed));
        var answer = new Answer();
        state.Routes.Enqueue(Route(answer, instanceIntent: true));

        var failure = await Assert.ThrowsAsync<AggregateException>(() =>
            pump.UnregisterSpotAsync(MailboxSource.SpotId, state).AsTask()
        );

        Assert.Equal([closed, other], failure.InnerExceptions);
        Assert.Equal(UnownedAnswer(true, false), await answer.Only());
    }

    [Fact]
    public async Task Spot_that_closed_its_execution_first_leaves_its_requests_to_the_unregistration()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"execution-closed-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var pump = Pump(host);
        var state = pump.RegisterSpot(spotId);
        await CloseInstanceAsync(host, spotId, first.Generation);
        Answer[] answers = [new(), new()];
        foreach (var answer in answers)
            state.Routes.Enqueue(Route(answer, instanceIntent: true));

        await pump.UnregisterSpotAsync(spotId, state).AsTask().WaitAsync(Wait);

        foreach (var answer in answers)
            Assert.Equal(UnownedAnswer(true, false), await answer.Only());
    }

    // The execution is open, and the admission of a route that left the native queue fails.
    [Fact]
    public async Task Request_whose_admission_fails_is_answered_and_the_next_one_still_runs()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"admission-failed-{Guid.NewGuid():N}";
        await host.RequestInstanceAsync(spotId);
        var state = Pump(host).RegisterSpot(spotId);
        var failures = new ConcurrentQueue<Exception>();
        host.Runtime.ErrorSink.UnhandledCallbackException += failures.Enqueue;
        var (refused, admitted, resource) = (new Answer(), new Answer(), new Resource());
        // A request without a correlation cannot enter the application queue.
        state.Routes.Enqueue(Route(refused, instanceIntent: true, resource));
        state.Routes.Enqueue(await InstanceRouteAsync(host, spotId, "next", admitted));

        await state
            .Raise(ZLinkBackendSpotDispatchEvent.RouteReadable)
            .Completion.AsTask()
            .WaitAsync(Wait);

        Assert.Equal(
            (RequestResult.Rejected, (uint)Pb.FrameworkErrorCode.RequestRejected),
            await refused.Only()
        );
        Assert.True(resource.Released.Task.IsCompleted);
        await admitted.Replied.Task.WaitAsync(Wait);
        Assert.Equal(["initial", "next"], host.State.InstanceHandlerMarkers);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Rejected,
            Assert.IsType<ZLinkFrameworkException>(Assert.Single(failures)).Kind
        );
    }

    // Finalization stops the execution before it drains the native queue the last time.
    [Fact]
    public async Task Infrastructure_request_drained_after_the_execution_stopped_is_answered()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"stopped-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var state = Pump(host).RegisterSpot(spotId);
        var (answer, resource) = (new Answer(), new Resource());
        state.Routes.Enqueue(
            await InstanceRouteAsync(
                host,
                spotId,
                "join",
                answer,
                resource,
                ZLinkRemoteActorJoinPackets.RequestPacketName
            )
        );
        (await InstanceActivationAsync(host, spotId, first.Generation)).FenceLocationExecution();

        await state
            .Raise(ZLinkBackendSpotDispatchEvent.RouteReadable)
            .Completion.AsTask()
            .WaitAsync(Wait);

        Assert.Equal(
            ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.ShuttingDown),
            await answer.Replied.Task.WaitAsync(Wait)
        );
        Assert.True(resource.Released.Task.IsCompleted);
    }

    // A closed incarnation forwards to its successor, which has closed its execution as well.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Request_forwarded_to_a_successor_that_closed_is_answered(bool draining)
    {
        await using var host = await SpotCloseHost.StartAsync();
        var (spotId, successorId) = ($"forwarding-{Guid.NewGuid():N}", $"next-{Guid.NewGuid():N}");
        var first = await host.RequestInstanceAsync(spotId);
        var next = await host.RequestInstanceAsync(successorId);
        var activation = await InstanceActivationAsync(host, spotId, first.Generation);
        var successor = await InstanceActivationAsync(host, successorId, next.Generation);
        activation.BeginCommittedClose("test");
        await activation.SetSuccessorAsync(successor, null, null, static commit => commit());
        await CloseInstanceAsync(host, successorId, next.Generation);
        if (draining)
            host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
        var (answer, resource) = (new Answer(), new Resource());
        var state = Pump(host).RegisterSpot(spotId);
        state.Routes.Enqueue(await InstanceRouteAsync(host, spotId, "lost", answer, resource));

        await state
            .Raise(ZLinkBackendSpotDispatchEvent.RouteReadable)
            .Completion.AsTask()
            .WaitAsync(Wait);

        await resource.Released.Task.WaitAsync(Wait);
        if (draining)
            Assert.Equal(
                ZLinkErrorWireNames.Name(ZLinkFrameworkErrorKind.ShuttingDown),
                await answer.Replied.Task.WaitAsync(Wait)
            );
        else
            Assert.Equal(UnownedAnswer(true, false), await answer.Only());
        Assert.Equal(0, host.Runtime.SnapshotOperationAdmissions().ActiveCount);
        Assert.DoesNotContain("lost", host.State.InstanceHandlerMarkers);
    }

    [Fact]
    public async Task Instance_intent_during_idle_OnClosing_runs_once_in_the_next_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromMilliseconds(20)
        );
        var spotId = $"idle-closing-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);

        // A request without the intent keeps its own result.
        var withoutIntent = Assert.IsType<ZLinkFrameworkException>(await host.RequestAsync(spotId));
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, withoutIntent.Kind);

        var reply = await RequestAcrossAsync(host, spotId, "after", host.State.ReleaseOnClosing);

        AssertRanOnceInNextIncarnation(host, first, reply, "after");
    }

    [Fact]
    public async Task Cold_activation_message_joining_an_idle_OnClosing_is_told_to_resolve_again()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceIdleTimeout: TimeSpan.FromMilliseconds(20)
        );
        var spotId = $"idle-joined-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        var first = await host.RequestInstanceAsync(spotId);
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);

        var joined = await AdmitRetainedIntentAsync(
            host,
            await InstanceActivationAsync(host, spotId, first.Generation),
            await InstanceAuthorityAsync(host, spotId),
            spotId,
            "joined"
        );
        var refusal = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            joined.WaitAsync(Wait)
        );
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotMoving, refusal.FrameworkFailureCode);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
    }

    [Fact]
    public async Task Idle_eviction_yields_to_an_accepted_request_that_has_not_started()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"idle-queued-{Guid.NewGuid():N}";
        var first = await host.RequestInstanceAsync(spotId);
        var activation = await InstanceActivationAsync(host, spotId, first.Generation);
        var (blocked, release) = (Signal(), Signal());
        var blocker = activation.PostLifecycleOperation(
            async (_, _) =>
            {
                blocked.TrySetResult();
                await release.Task;
                return true;
            }
        );
        Assert.NotNull(blocker);
        try
        {
            await blocked.Task.WaitAsync(Wait);
            var pending = host.RequestInstanceAsync(spotId, "queued");
            await ObserveOwnerAcceptanceAsync(activation).WaitAsync(Wait);

            var eviction = EvictIdleAsync(activation);
            await ObserveIdleDecisionAsync(activation, eviction).WaitAsync(Wait);
            release.TrySetResult();

            var reply = await pending.WaitAsync(Wait);
            Assert.False(await eviction.WaitAsync(Wait));
            Assert.Equal(first.Generation, reply.Generation);
            Assert.Equal(["initial", "queued"], host.State.InstanceHandlerMarkers);
            Assert.Equal(0, host.State.OnClosingCalls);
        }
        finally
        {
            release.TrySetResult();
            await blocker.WaitAsync(Wait);
        }
    }

    // A Spot that took longer to create than the idle timeout is an idle candidate before its
    // first message has started.
    [Fact]
    public async Task Idle_eviction_yields_to_the_first_message_of_a_new_incarnation()
    {
        await using var host = await SpotCloseHost.StartAsync();
        var spotId = $"idle-first-{Guid.NewGuid():N}";
        Task<bool>? eviction = null;
        host.State.OnInstanceInitializing = context =>
        {
            var activation = (ZLinkSpotActivation)context;
            using (ExecutionContext.SuppressFlow())
                eviction = Task.Run(() => EvictIdleAsync(activation));
            Assert.True(ObserveIdleDecisionAsync(activation, eviction).Wait(Wait));
        };

        var reply = await host.RequestInstanceAsync(spotId).WaitAsync(Wait);

        Assert.False(await eviction!.WaitAsync(Wait));
        Assert.Equal("initial", reply.Marker);
        Assert.Equal(["initial"], host.State.InstanceHandlerMarkers);
        Assert.Equal(0, host.State.OnClosingCalls);
    }

    [Fact]
    public async Task First_requests_run_once_when_creation_outlasts_the_idle_timeout()
    {
        const int spots = 40;
        var idleTimeout = TimeSpan.FromMilliseconds(1);
        var relocation = new InMemoryRelocationStore();
        await using var host = await SpotCloseHost.StartAsync(
            relocationStore: relocation,
            instanceIdleTimeout: idleTimeout
        );
        host.State.OnInstanceInitializing = _ =>
        {
            var started = Stopwatch.GetTimestamp();
            Assert.True(
                SpinWait.SpinUntil(() => Stopwatch.GetElapsedTime(started) > idleTimeout, Wait)
            );
        };
        var markers = Enumerable.Range(0, spots).Select(static index => $"first-{index}").ToArray();
        var failures = new List<string>();

        foreach (var marker in markers)
            try
            {
                await host.RequestInstanceAsync($"{marker}-{Guid.NewGuid():N}", marker);
            }
            catch (ZLinkFrameworkException failure)
            {
                failures.Add($"{marker}: {failure.Kind} {failure.Message}");
            }

        output.WriteLine($"Stored activation messages left: {relocation.Payloads.Count}");
        Assert.Empty(failures);
        Assert.Equal(markers, host.State.InstanceHandlerMarkers);
    }

    // Sends one Instance intent request into a held Close, waits until the owner has refused it
    // and the caller reads the authority again, then lets the Close finish.
    private static async Task<SpotCloseInstanceReply> RequestAcrossAsync(
        SpotCloseHost host,
        string spotId,
        string marker,
        TaskCompletionSource releaseClose
    )
    {
        // The first read can be the initial resolution.
        var resolvedAgain = Signal();
        var reads = 0;
        host.Store.BeforeRead = key =>
        {
            if (
                key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                && Interlocked.Increment(ref reads) == 2
            )
                resolvedAgain.TrySetResult();
            return Task.CompletedTask;
        };
        var pending = host.RequestInstanceAsync(spotId, marker);
        await Task.WhenAny(pending, resolvedAgain.Task).WaitAsync(Wait);
        host.Store.BeforeRead = null;
        releaseClose.TrySetResult();
        return await pending.WaitAsync(Wait);
    }

    private static void AssertRanOnceInNextIncarnation(
        SpotCloseHost host,
        SpotCloseInstanceReply first,
        SpotCloseInstanceReply reply,
        string marker
    )
    {
        Assert.Equal(marker, reply.Marker);
        Assert.NotEqual(first.Generation, reply.Generation);
        Assert.Equal(["initial", marker], host.State.InstanceHandlerMarkers);
    }

    private static async Task CloseInstanceAsync(
        SpotCloseHost host,
        string spotId,
        ulong generation
    )
    {
        Assert.True(
            await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.CloseAsync(spotId, generation, CancellationToken.None)
                .AsTask()
                .WaitAsync(Wait)
        );
        Assert.Equal("Missing", await host.AuthorityAsync(spotId));
    }

    private static async Task<ZLinkSpotActivation> InstanceActivationAsync(
        SpotCloseHost host,
        string spotId,
        ulong generation
    )
    {
        var activation = await host
            .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
            .Catalog.TryGetInstanceActivationAsync(spotId, SpotCloseHost.InstanceType, generation);
        Assert.NotNull(activation);
        return activation;
    }

    private static async Task<ZLinkAuthoritySnapshot> InstanceAuthorityAsync(
        SpotCloseHost host,
        string spotId
    ) =>
        Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await host
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;

    // The step of the idle sweep that decides and seals.
    private static Task<bool> EvictIdleAsync(ZLinkSpotActivation activation) =>
        activation
            .TryCloseIfNoActorsAsync(
                ZLinkSpotCloseReason.IdleEvicted,
                ZLinkSpotClosingDeadline.After(Wait, TimeProvider.System),
                requireNoActors: true,
                CancellationToken.None
            )
            .AsTask();

    private static async Task ObserveIdleDecisionAsync(
        ZLinkSpotActivation activation,
        Task<bool> eviction
    )
    {
        while (!eviction.IsCompleted && !activation.HasClosingSeal)
            await Task.Yield();
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Holds every record the mailboxes of this host give to the dispatch pump.
    private static GatedRequestSource HoldRequestSource(SpotCloseHost host)
    {
        var gate = new GatedRequestSource(
            new ZLinkRequestSourceFenceResolver(
                host.Runtime.Services.GetRequiredService<IZLinkMeshNodeLocationResolver>(),
                host.Runtime.Services.GetRequiredService<ZLinkOwnerLeaseTracker>(),
                SpotCloseHost.MeshName
            )
        );
        Assert
            .IsAssignableFrom<IZLinkBackendRequestSourceFenceObserver>(
                host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
            )
            .SetRequestSourceAcceptance(gate);
        return gate;
    }

    // The mailbox gives a request to the dispatch pump, and the Spot leaves before the pump
    // looks for it.
    private static async Task<T> DispatchAcrossCloseAsync<T>(
        SpotCloseHost host,
        string spotId,
        ulong generation,
        Func<Task<T>> request,
        bool draining
    )
    {
        var gate = HoldRequestSource(host);
        var pending = request();
        try
        {
            await gate.Entered.Task.WaitAsync(Wait);
            await CloseInstanceAsync(host, spotId, generation);
            if (draining)
                host.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
        }
        finally
        {
            gate.Release.TrySetResult();
        }
        return await pending.WaitAsync(Wait);
    }

    private static async Task ObserveQueuedRecordsAsync(SpotCloseHost host, ulong records)
    {
        while (host.Runtime.Status.Capacity.ApplicationJobQueue.QueuedApplicationJobs < records)
            await Task.Yield();
    }

    private static ZLinkMeshDispatchPump Pump(SpotCloseHost host) =>
        Assert
            .IsType<ZLinkBackendSpotNodeWrapper>(
                host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node
            )
            .Pump;

    private static (RequestResult, uint) UnownedAnswer(
        bool instanceIntent,
        bool draining,
        bool actor = false
    ) =>
        draining ? (RequestResult.Terminated, (uint)Pb.FrameworkErrorCode.Unspecified)
        : instanceIntent ? (RequestResult.Conflict, (uint)Pb.FrameworkErrorCode.SpotMoving)
        : (
            RequestResult.NotFound,
            (uint)(
                actor
                    ? Pb.FrameworkErrorCode.ActorRouteNotFound
                    : Pb.FrameworkErrorCode.SpotRouteNotFound
            )
        );

    private static ZLinkBackendRouteReceived Route(
        Answer answer,
        bool instanceIntent,
        Resource? resource = null
    ) =>
        new(
            [],
            null,
            null,
            1,
            answer.Reply,
            instanceIntent: instanceIntent,
            terminalReply: answer.Terminal,
            payloadOwner: resource
        );

    // A complete Instance intent request as the dispatch pump queues it.
    private static async Task<ZLinkBackendRouteReceived> InstanceRouteAsync(
        SpotCloseHost host,
        string spotId,
        string marker,
        Answer answer,
        Resource? resource = null,
        string packetName = nameof(SpotCloseProbeRequest)
    )
    {
        var node = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        var authority = await InstanceAuthorityAsync(host, spotId);
        var operationId = node.AllocateOperationId();
        var generation = node.MeshStatus().LifecycleGeneration;
        var ownerLease = checked((ulong)authority.OwnerLeaseGeneration);
        return new ZLinkBackendRouteReceived(
            ZLinkClientCallCodec.EncodeEnvelopeParts(
                ZLinkClientCallCodec.CreateEnvelope(
                    TimeProvider.System,
                    ZLinkMessageKind.Request,
                    SpotCloseHost.MeshName,
                    packetName,
                    Wait
                ),
                new SpotCloseProbeRequest(marker),
                host.Runtime.Registration.Codecs
            ),
            node.RoutingId,
            string.Empty,
            operationId.Low,
            answer.Reply,
            operationId: operationId,
            targetNodeGeneration: generation,
            authorityOwnerGeneration: authority.AuthorityOwnerGeneration,
            ownerLeaseGeneration: ownerLease,
            sourceNodeGeneration: generation,
            requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                authority.OwnerId,
                ownerLease,
                node.RoutingId,
                generation
            ),
            deadlineUnixMs: checked(
                (ulong)DateTimeOffset.UtcNow.Add(Wait).ToUnixTimeMilliseconds()
            ),
            payloadOwner: resource,
            instanceIntent: true,
            terminalReply: answer.Terminal
        );
    }

    private static MeshReceiveRecord Record(
        MeshRecordKind kind,
        Func<RequestResult, uint, SubmitResult>? terminalReply = null,
        bool instanceIntent = false,
        string sourceSpotId = "sender"
    ) =>
        new(
            kind,
            MeshReadyDomains.Application,
            RoutingId.From("source"),
            sourceSpotId,
            1,
            new ActorRef("source-actor", 1, SpotCloseHost.MeshName, RoutingId.From("source")),
            default,
            kind == MeshRecordKind.SpotControl && terminalReply is not null
                ? MeshOperationKind.ActorJoin
                : default,
            "channel",
            "topic",
            null,
            0,
            0,
            0,
            0,
            kind == MeshRecordKind.SpotControl
                ? new ActorControlRecord(
                    ActorLifecycleKind.Joined,
                    default,
                    default,
                    string.Empty,
                    MailboxSource.SpotId,
                    0,
                    1,
                    0,
                    0,
                    0
                )
                : null,
            terminalReply: terminalReply,
            instanceIntent: instanceIntent
        );

    private static ZLinkMeshDispatchPump StartPump(
        out MailboxSource mailbox,
        string ownerSpotId = MailboxSource.SpotId
    )
    {
        var node = DispatchProxy.Create<IMeshNode, MailboxSource>();
        mailbox = (MailboxSource)(object)node;
        mailbox.OwnerSpotId = ownerSpotId;
        var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        pump.EnsureStarted();
        return pump;
    }

    // The answers one request got. More than one is a failure.
    private sealed class Answer
    {
        private readonly TaskCompletionSource _answered = Signal();
        internal ConcurrentQueue<(RequestResult, uint)> Terminals { get; } = new();
        internal TaskCompletionSource<string?> Replied { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal SubmitResult Terminal(RequestResult result, uint failureCode)
        {
            Terminals.Enqueue((result, failureCode));
            _answered.TrySetResult();
            return SubmitResult.Ok;
        }

        internal SubmitResult Reply(IReadOnlyList<Message> parts)
        {
            Assert.True(Replied.TrySetResult(ZLinkEnvelopeCodec.DecodeHeader(parts).ErrorCode));
            return SubmitResult.Ok;
        }

        internal async Task<(RequestResult, uint)> Only()
        {
            await _answered.Task.WaitAsync(Wait);
            Assert.False(Replied.Task.IsCompleted);
            return Assert.Single(Terminals);
        }
    }

    private sealed class Resource : IDisposable
    {
        internal TaskCompletionSource Released { get; } = Signal();

        public void Dispose() => Released.TrySetResult();
    }

    // Stops the pump between finding the Spot and queueing the record.
    private sealed class GatedParts : IReadOnlyList<Message>, IDisposable
    {
        private readonly Message _part = Message.From("part");
        internal TaskCompletionSource Entered { get; } = Signal();
        internal ManualResetEventSlim Release { get; } = new();

        public int Count => 1;

        public Message this[int index]
        {
            get
            {
                Entered.TrySetResult();
                Assert.True(Release.Wait(Wait));
                return _part;
            }
        }

        public IEnumerator<Message> GetEnumerator()
        {
            yield return _part;
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public void Dispose()
        {
            Release.Set();
        }
    }

    private sealed record MailboxRecord(
        MeshReceiveRecord Record,
        IReadOnlyList<Message>? Parts = null,
        IDisposable? Resource = null
    );

    // A node with one mailbox, so a test decides which records the pump takes in one claim.
    private class MailboxSource : DispatchProxy
    {
        internal const string SpotId = "owner";
        private MailboxRecord[]? _records;
        private Func<MeshReadyDomains, MeshReadyDomains>? _ready;
        internal string OwnerSpotId { get; set; } = SpotId;

        internal void Deliver(MailboxRecord[] records)
        {
            Volatile.Write(ref _records, records);
            _ready!(MeshReadyDomains.Application);
        }

        protected override object? Invoke(MethodInfo? method, object?[]? arguments)
        {
            switch (method!.Name)
            {
                case nameof(IMeshNode.SetReadyHandler):
                    _ready = (Func<MeshReadyDomains, MeshReadyDomains>?)arguments![0];
                    return null;
                case nameof(IMeshNode.DrainReadyAsync):
                    if (Interlocked.Exchange(ref _records, null) is { } records)
                        ((MeshReadyBatch)arguments![1]!).Add(
                            new(
                                MeshOwnerKind.Spot,
                                MeshReadyDomains.Application,
                                OwnerSpotId,
                                default
                            ),
                            new MeshClaim
                            {
                                Receiver = (batch, _) =>
                                {
                                    foreach (var (record, parts, resource) in records)
                                        batch.Add(record, parts ?? [], resource);
                                    return ValueTask.FromResult(true);
                                },
                            }
                        );
                    return ValueTask.FromResult(false);
                case nameof(IMeshNode.CloseSubmissions):
                    return null;
                default:
                    throw new NotSupportedException(method.Name);
            }
        }
    }

    private sealed class GatedRequestSource(IZLinkBackendRequestSourceAcceptance inner)
        : IZLinkBackendRequestSourceAcceptance
    {
        internal TaskCompletionSource Entered { get; } = Signal();
        internal TaskCompletionSource Release { get; } = Signal();

        public async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
            ZLinkServiceWireCodec.RequestSourceFence? polled,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            CancellationToken cancellationToken
        )
        {
            Entered.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
            return await inner.AcceptAsync(
                polled,
                sourceNodeRid,
                sourceNodeGeneration,
                cancellationToken
            );
        }
    }
}
