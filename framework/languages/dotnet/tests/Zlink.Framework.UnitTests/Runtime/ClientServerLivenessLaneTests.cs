using System.Diagnostics;
using System.Reflection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class ClientServerLivenessLaneTests
{
    [Fact]
    public async Task Server_expired_peer_not_found_does_not_stop_other_peer_probe()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var expiredDealer = context.CreateDealerSocket();
        using var liveDealer = context.CreateDealerSocket();
        liveDealer.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        expiredDealer.SetRoutingId(RoutingId.From("expired-client"));
        liveDealer.SetRoutingId(RoutingId.From("live-client"));
        var endpoint = $"inproc://expired-server-peer-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        expiredDealer.Connect(endpoint);
        liveDealer.Connect(endpoint);
        using (var ready = Message.From("ready"))
            expiredDealer.Send().Message(ready).Submit();
        using (var ready = Message.From("ready"))
            liveDealer.Send().Message(ready).Submit();
        using (var received = Received.Create())
        {
            Assert.True(router.Recv(received));
            Assert.True(router.Recv(received));
        }

        var failures = new AuditRuntimeFailureReporter();
        var time = new ControllableTimeProvider();
        var identity = CreateIdentity(failures, endpoint, time);
        var expiredRid = expiredDealer.GetRoutingId();
        var liveRid = liveDealer.GetRoutingId();
        await identity.AdmitPeerAsync(
            expiredRid,
            await identity.BeginAdmissionAsync(expiredRid, 4096, 1)
        );
        router.DisconnectRid(expiredRid);
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout);
        await identity.AdmitPeerAsync(
            liveRid,
            await identity.BeginAdmissionAsync(liveRid, 4096, 2)
        );

        await identity.TickLivenessAsync(router, new CurrentReceiveTurn(), CancellationToken.None);
        await WaitForLivenessProbeCountAsync(identity, 1);

        using var probe = Received.Create();
        Assert.True(liveDealer.Recv(probe));
        Assert.True(ZLinkClientServerControlProtocol.TryDecodeLivenessProbe(probe.Parts, out _));
        Assert.Empty(failures.Failures);
        Assert.Equal(1, await identity.GetAdmittedPeerCountAsync());
    }

    [Fact]
    public async Task Server_expired_peer_disconnect_error_is_reported_and_other_peer_continues()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var nativeRouter = context.CreateRouterSocket();
        using var liveDealer = context.CreateDealerSocket();
        liveDealer.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        liveDealer.SetRoutingId(RoutingId.From("live-client"));
        var endpoint = $"inproc://failed-server-peer-{Guid.NewGuid():N}";
        nativeRouter.Bind(endpoint);
        liveDealer.Connect(endpoint);
        using (var ready = Message.From("ready"))
            liveDealer.Send().Message(ready).Submit();
        using (var received = Received.Create())
            Assert.True(nativeRouter.Recv(received));

        var failure = new InvalidOperationException("disconnect failed");
        var router = DispatchProxy.Create<IRouterSocket, DisconnectFailureRouter>();
        ((DisconnectFailureRouter)(object)router).Initialize(nativeRouter, failure);
        var failures = new AuditRuntimeFailureReporter();
        var time = new ControllableTimeProvider();
        var identity = CreateIdentity(failures, endpoint, time);
        var expiredRid = RoutingId.From("expired-client");
        var liveRid = liveDealer.GetRoutingId();
        await identity.AdmitPeerAsync(
            expiredRid,
            await identity.BeginAdmissionAsync(expiredRid, 4096, 1)
        );
        // Liveness deadlines are created from the same clock that advances for the tick.
        // Move it after admission so the expiry is reached without modifying private state.
        time.AdvanceMonotonic(ZLinkServiceLiveness.PeerTimeout);
        await identity.AdmitPeerAsync(
            liveRid,
            await identity.BeginAdmissionAsync(liveRid, 4096, 2)
        );

        await identity.TickLivenessAsync(router, new CurrentReceiveTurn(), CancellationToken.None);
        await WaitForLivenessProbeCountAsync(identity, 1);

        using var probe = Received.Create();
        Assert.True(liveDealer.Recv(probe));
        Assert.True(ZLinkClientServerControlProtocol.TryDecodeLivenessProbe(probe.Parts, out _));
        Assert.Same(failure, Assert.Single(failures.Failures));
        Assert.Equal(1, await identity.GetAdmittedPeerCountAsync());
    }

    private static ZLinkClientServerServerIdentity CreateIdentity(
        AuditRuntimeFailureReporter failures,
        string endpoint,
        TimeProvider? time = null
    ) =>
        new(
            "work",
            RoutingId.From("server"),
            1,
            "plaintext",
            1,
            4096,
            endpoint,
            time ?? TimeProvider.System,
            failures
        );

    private static async Task WaitForLivenessProbeCountAsync(
        ZLinkClientServerServerIdentity identity,
        long expected
    )
    {
        var startedAt = Stopwatch.GetTimestamp();
        while (identity.LivenessProbeCount < expected)
        {
            if (Stopwatch.GetElapsedTime(startedAt) >= TimeSpan.FromSeconds(5))
                throw new TimeoutException("The server liveness probe was not sent.");
            await Task.Delay(TimeSpan.FromMilliseconds(10));
        }
    }

    public class DisconnectFailureRouter : DispatchProxy
    {
        private IRouterSocket _inner = null!;
        private Exception _failure = null!;

        internal void Initialize(IRouterSocket inner, Exception failure)
        {
            _inner = inner;
            _failure = failure;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name == nameof(IRouterSocket.DisconnectRid))
                throw _failure;
            try
            {
                return targetMethod.Invoke(_inner, args);
            }
            catch (TargetInvocationException error) when (error.InnerException is not null)
            {
                System
                    .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error.InnerException)
                    .Throw();
                throw;
            }
        }
    }

    [Fact]
    public async Task Fatal_pool_failure_ends_server_source_and_is_reported_once()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ClientServerLivenessLaneTests),
                nameof(Fatal_pool_failure_ends_server_source_and_is_reported_once)
            )
        )
            return;
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var failure = new InvalidOperationException("fatal server pool");
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller
        {
            BeforeWait = () => throw failure,
        };
        var source = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var stop = new CancellationTokenSource();
        using var errors = new ZLinkRuntimeErrorSink();
        var reports = 0;
        Exception? reported = null;
        errors.UnhandledCallbackException += exception =>
        {
            reported = exception;
            Interlocked.Increment(ref reports);
        };
        var runner = new ZLinkRuntimeTaskRunner(errors, stop.Token);
        using var queue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                int.MaxValue,
                1
            )
        );
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("fatal-server"),
            1,
            "plaintext",
            1,
            4096,
            "inproc://fatal-server",
            TimeProvider.System,
            errors
        );
        var loop = new ZLinkChannelReceiveLoop(null!, null!);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = runner.Run(
            "server-fatal-test",
            token =>
            {
                var receiving = loop.RunClientServerLoop(
                    "work",
                    router,
                    identity,
                    queue,
                    errors,
                    token,
                    token
                );
                started.TrySetResult();
                return receiving;
            }
        );
        try
        {
            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await poller.FirstWait.Task.WaitAsync(TimeSpan.FromSeconds(5));
            poller.AllowWait();
            await ended.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, Volatile.Read(ref reports));
            Assert.Same(failure, reported);
        }
        finally
        {
            await stop.CancelAsync();
            poller.ReleaseWait();
            await ended.WaitAsync(TimeSpan.FromSeconds(5));
            await runner.StopAsync();
            Assert.Same(failure, await Record.ExceptionAsync(() => source.DisposeAsync().AsTask()));
        }
    }

    [Fact]
    public async Task Server_probe_admission_does_not_hold_the_receive_turn()
    {
        const int maximumFillerRecords = 32;
        using var context = Systems.Zlink.Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        router.Options.SendHighWaterMark = 1;
        dealer.Options.ReceiveHighWaterMark = 1;
        router.Options.Linger = TimeSpan.Zero;
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        var rid = RoutingId.From("blocked-probe-client");
        dealer.SetRoutingId(rid);
        var endpoint = $"inproc://blocked-server-probe-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        using (var ready = Message.From("ready"))
            dealer.Send().Message(ready).Submit();
        using (var received = Received.Create())
            Assert.True(router.Recv(received));
        using var completions = new TestCompletionPollerDriver(router);
        using var cancellation = new CancellationTokenSource();
        var accepted = 0;
        SendSubmission pending = default;
        for (; accepted < maximumFillerRecords; accepted++)
        {
            using var filler = Message.From(new byte[] { 1 });
            var submitted = router.Send(rid).Message(filler).Async(cancellation.Token);
            if (submitted.Result == SubmitResult.Backpressured)
            {
                pending = submitted;
                break;
            }
            Assert.Equal(SubmitResult.Ok, submitted.Result);
        }
        Assert.Equal(SubmitResult.Backpressured, pending.Result);
        Assert.False(pending.Admitted.IsCompleted);
        var failures = new AuditRuntimeFailureReporter();
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("probe-server"),
            1,
            "plaintext",
            1,
            4096,
            endpoint,
            TimeProvider.System,
            failures
        );
        await identity.AdmitPeerAsync(
            rid,
            await identity.BeginAdmissionAsync(rid, 4096, 1)
        );
        var tick = identity.TickLivenessAsync(router, new CurrentReceiveTurn(), cancellation.Token);
        try
        {
            // No peer read can release HWM until the receive-turn assertion finishes.
            Assert.True(tick.IsCompletedSuccessfully);
            Assert.Equal(0, identity.LivenessProbeCount);
        }
        finally
        {
            for (var index = 0; index < accepted + 2; index++)
            {
                using var received = Received.Create();
                Assert.True(dealer.Recv(received));
                if (index == accepted + 1)
                    Assert.True(
                        ZLinkClientServerControlProtocol.TryDecodeLivenessProbe(
                            received.Parts,
                            out _
                        )
                    );
            }
            await tick;
            await pending.Admitted;
            using var completionGuard = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (identity.LivenessProbeCount == 0)
            {
                completionGuard.Token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
            await cancellation.CancelAsync();
        }
        Assert.Equal(1, identity.LivenessProbeCount);
        Assert.Empty(failures.Failures);
    }

    [Fact]
    public async Task Server_probe_failure_reaches_the_existing_runtime_failure_reporter()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var endpoint = $"inproc://failed-server-probe-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        var failures = new AuditRuntimeFailureReporter();
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("probe-server"),
            1,
            "plaintext",
            1,
            4096,
            endpoint,
            TimeProvider.System,
            failures
        );
        await identity.AdmitPeerAsync(
            RoutingId.From("missing-probe-client"),
            await identity.BeginAdmissionAsync(RoutingId.From("missing-probe-client"), 4096, 1)
        );

        await identity.TickLivenessAsync(router, new CurrentReceiveTurn(), CancellationToken.None);

        Assert.IsType<ZlinkSubmitException>(Assert.Single(failures.Failures));
        Assert.Equal(0, identity.LivenessProbeCount);
    }

    [Fact]
    public async Task Server_ack_without_a_reply_token_is_delivered()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        dealer.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        var rid = RoutingId.From("ack-client");
        dealer.SetRoutingId(rid);
        var endpoint = $"inproc://server-ack-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        const ulong probeId = 17;
        using (var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(probeId))
            dealer.Send().Message(probe).Submit();
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        Assert.Null(received.ReplyToken);
        var failures = new AuditRuntimeFailureReporter();
        var identity = new ZLinkClientServerServerIdentity(
            "work",
            RoutingId.From("ack-server"),
            1,
            "plaintext",
            1,
            4096,
            endpoint,
            TimeProvider.System,
            failures
        );

        var replies = new ZLinkClientServerControlReplyQueue(
            "work",
            router,
            identity,
            failures,
            static () => { }
        );
        ZLinkChannelReceiveLoop.ReplyClientServerControl(received, identity, replies);

        Assert.Equal(1, identity.ReceivedLivenessProbeCount);
        using var ack = Received.Create();
        Assert.True(dealer.Recv(ack));
        Assert.True(
            ZLinkClientServerControlProtocol.TryDecodeLivenessAck(ack.Parts, out var actual)
        );
        Assert.Equal(probeId, actual);
        Assert.Empty(failures.Failures);
        await replies.StopAsync();
    }

    // State ownership §6 type ②: native completion before the first await is a valid
    // schedule. Exercise the Connection's actual admission and timer probe entry points.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Completed_native_probe_reply_does_not_reenter_connection_lane(
        bool afterAdmission
    )
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Systems.Zlink.Zlink.CreatePoller();
        poller.Add(router, PollEventFlags.PollIn, 1);
        poller.Add(dealer, PollEventFlags.PollCompletion, 2);
        var endpoint = $"inproc://completed-liveness-{Guid.NewGuid():N}";
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        var barrier = new CompletedReplyDealer(dealer, router, poller);
        var time = new ControllableTimeProvider();
        await using var deadlineOwner = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        await using var deadlines = new Zlink.Framework.Runtime.Messaging.ZLinkRequestDeadlineIndex(
            deadlineOwner,
            time
        );
        var failures = new AuditRuntimeFailureReporter();
        using var stop = new CancellationTokenSource();
        // Only Framework state is inspected. Binding calls, request/reply and completion
        // draining all use public APIs; no production hook or binding reflection is needed.
        var connection = new ZLinkClientServerClientRuntime.Connection(
            "work",
            endpoint,
            null,
            barrier,
            stop.Token,
            (_, _) => { },
            _ => { },
            time,
            failures,
            new ZLinkRuntimeTaskRunner(failures, stop.Token),
            deadlines
        );
        var lane = connection._lane;
        var requests = connection._requestTasks;
        using var admissionStop = CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
        connection._admissionStop = admissionStop;
        const uint maximumMessageBytes = 4096;
        connection._normalizedEffectiveMaxMessageBytes = maximumMessageBytes;
        var admission = new ZLinkClientServerControlProtocol.Admission(
            "work",
            RoutingId.From("probe-server"),
            1,
            1,
            100,
            ZLinkFrameworkRuntimeState.Serving,
            "plaintext",
            maximumMessageBytes,
            endpoint
        );
        try
        {
            using var reply = ZLinkClientServerControlProtocol.EncodeAdmission(admission);
            Assert.True(connection.ApplyAdmission([reply], 1UL, 0UL));
            var first = await lane.RunAsync(() => requests.ToArray());
            await Task.WhenAll(first);
            Assert.Equal(1L, connection.LivenessAckCount);
            if (afterAdmission)
            {
                // Advance only the monotonic clock, then run the timer's state transition.
                // No elapsed-time wait or scheduling race is needed to reach the next probe.
                time.AdvanceMonotonic(ZLinkServiceLiveness.ProbeInterval);
                await lane.RunAsync(() =>
                    connection.ProgressLivenessUnderState(admissionStop.Token, out _)
                );
                var next = await lane.RunAsync(() => requests.ToArray());
                await Task.WhenAll(next);
                Assert.Equal(2L, connection.LivenessAckCount);
            }
            Assert.Equal(afterAdmission ? 2 : 1, barrier.CompletedReplies);
            Assert.Empty(failures.Failures);
        }
        finally
        {
            // Join even the faulted pre-fix request and cancel/join the liveness loop before
            // releasing native resources. Nothing closes a socket while a child still uses it.
            await admissionStop.CancelAsync();
            foreach (var request in await lane.RunAsync(() => requests.ToArray()))
            {
                try
                {
                    await request;
                }
                catch (Exception) when (request.IsFaulted || request.IsCanceled) { }
            }
            if (connection._livenessTask is Task liveness)
            {
                try
                {
                    await liveness;
                }
                catch (OperationCanceledException) when (admissionStop.IsCancellationRequested) { }
            }
            await lane.DisposeAsync();
        }
    }

    private sealed class CompletedReplyDealer(
        IDealerSocket inner,
        IRouterSocket router,
        IPoller poller
    ) : PressureSocket<IDealerSocket>(inner), IDealerSocket
    {
        internal int CompletedReplies { get; private set; }
        public new DealerSocketOptions Options => inner.Options;

        public void SetRoutingId(RoutingId rid) => inner.SetRoutingId(rid);

        public RoutingId GetRoutingId() => inner.GetRoutingId();

        public SendOperation Send() => inner.Send();

        public RequestOperation Request() => new CompletedReplyRequest(inner.Request(), this);

        private void CompleteReply(RequestSubmission result)
        {
            var events = new PollEvent[2];
            while (!result.Reply.IsCompleted)
            {
                Assert.True(poller.Wait(events, TimeSpan.FromSeconds(5)) > 0);
                using var received = Received.Create();
                if (!router.Recv(received, RecvFlags.DontWait))
                    continue;
                Assert.True(
                    ZLinkClientServerControlProtocol.TryDecodeLivenessProbe(
                        received.Parts,
                        out var probeId
                    )
                );
                using var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(probeId);
                received.Reply().Message(ack).Submit();
            }
            // The original c1878 native-reply barrier, held entirely in the fixture.
            _ = result.Reply.GetAwaiter().GetResult();
            CompletedReplies++;
        }

        private sealed class CompletedReplyRequest(
            RequestOperation request,
            CompletedReplyDealer owner
        ) : RequestOperation, RequestSubmitOperation
        {
            private RequestSubmitOperation _submission = null!;

            public RequestSubmitOperation Message(Message message)
            {
                _submission = _submission is null
                    ? request.Message(message)
                    : _submission.Message(message);
                return this;
            }

            public RequestSubmitOperation Timeout(TimeSpan timeout)
            {
                _submission = _submission.Timeout(timeout);
                return this;
            }

            public IReadOnlyList<Message> Submit() => throw new NotSupportedException();

            public RequestSubmission Async(CancellationToken cancellationToken = default)
            {
                var result = _submission.Async(cancellationToken);
                owner.CompleteReply(result);
                return result;
            }
        }
    }

    // These unit calls already own the synthetic receive turn; the existing
    // completion driver remains the router's only native poller.
    private sealed class CurrentReceiveTurn : IZLinkBackendSocketPoller
    {
        public ValueTask ResumeAsync() => ValueTask.CompletedTask;

        public ValueTask<ZLinkBackendSocketReadiness> WaitAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
