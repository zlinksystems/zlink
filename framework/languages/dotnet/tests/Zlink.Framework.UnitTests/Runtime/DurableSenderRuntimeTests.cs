using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed partial class StatefulServiceRuntimeTests
{
    [Theory]
    [InlineData(true, false, false, true, false)]
    [InlineData(false, false, false, true, false)]
    [InlineData(true, true, false, true, false)]
    [InlineData(true, true, true, true, false)]
    [InlineData(false, false, false, false, false)]
    [InlineData(true, true, false, true, true)]
    public async Task DurableSenderIntentRemovalAndPhysicalDisconnectEndWithoutResubmission(
        bool removeIntent,
        bool removeExpectationFirst,
        bool ownerDisconnects,
        bool observeExpectation,
        bool holdIntentNotification
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        var deadlineTime = new ControllableTimeProvider();
        var timeout = TimeSpan.FromSeconds(5);
        await using var source = NewNode(
            context,
            "lifecycle-source",
            deadlineTimeProvider: deadlineTime
        );
        var completionReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        source.SetReadyHandler(domains =>
        {
            completionReady.TrySetResult();
            return domains;
        });
        var replySubmissions = 0;
        await using var target = new ZLinkManagedMeshNode(
            context,
            "mesh",
            deadlineTimeProvider: deadlineTime,
            nativeTerminalReplySubmitOverride: reply =>
            {
                if (Interlocked.Increment(ref replySubmissions) > 1)
                    reply.Submit();
                return SubmitResult.Ok;
            }
        );
        target.SetRoutingId(RoutingId.From("lifecycle-target"));
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://lifecycle-source-{suffix}";
        var targetEndpoint = $"inproc://lifecycle-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        var createTarget = new RecordingActorCreateOperationTarget("mesh");
        target.SetActorCreateOperationTarget(createTarget);
        if (observeExpectation)
            source.SetPeerExpectation(
                target.RoutingId,
                targetEndpoint,
                ZLinkServiceSecurityIdentity.Plaintext,
                target.Status().LifecycleGeneration
            );
        source.Start();
        target.Start();
        // The source has an inbound peer, so closing the target's outbound
        // connection produces a physical disconnect without an automatic reconnect.
        if (ownerDisconnects)
            source.ConnectPeer(targetEndpoint, target.RoutingId);
        else
            target.ConnectPeer(sourceEndpoint, source.RoutingId);
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        var reservation = new ObjectReservationFence(
            "lifecycle-reservation",
            "lifecycle-store",
            11,
            13,
            target.RoutingId,
            target.Status().LifecycleGeneration,
            "lifecycle-owner",
            7,
            1
        );
        var deadlineUnixMs = checked(
            (ulong)deadlineTime.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.CreateActorRemote(
                target.RoutingId,
                "lifecycle-actor",
                "Sample.LifecycleActor",
                reservation,
                deadlineUnixMs,
                out var operation,
                timeout
            )
        );
        await WaitUntilAsync(() => Volatile.Read(ref replySubmissions) == 1);
        Assert.Equal(1, createTarget.CreateCount);
        if (holdIntentNotification)
        {
            // Hold cleanup outside the state turn until the durable owner has
            // published its terminal. Retirement itself must already be visible.
            source.PeerConnectionIntentRemoved += _ =>
                () => completionReady.Task.WaitAsync(timeout).GetAwaiter().GetResult();
        }
        var terminalBeforeRouteLoss = removeExpectationFirst && !ownerDisconnects;
        if (removeExpectationFirst)
        {
            source.RemovePeerExpectation(target.RoutingId, targetEndpoint);
            if (terminalBeforeRouteLoss)
            {
                await completionReady.Task.WaitAsync(timeout);
                var completion = Assert.Single(
                    DrainRecords(source),
                    record =>
                        record.OperationId == operation && record.Kind == MeshRecordKind.Completion
                );
                Assert.Equal((int)RequestResult.NotConnected, completion.TerminalResult);
            }
            else
            {
                Assert.DoesNotContain(
                    DrainRecords(source),
                    record => record.OperationId == operation
                );
            }
        }
        if (ownerDisconnects)
            source.DisconnectPeer(target.RoutingId);
        else
            target.DisconnectPeer(source.RoutingId);
        await WaitUntilAsync(() => source.Status().AdmittedPeerCount == 0);
        if (!removeIntent && observeExpectation)
        {
            // Physical loss completes independently of the frozen owner deadline.
            Assert.Equal(0, deadlineTime.ActiveTimerCount);
        }

        if (removeIntent)
        {
            if (!ownerDisconnects && !removeExpectationFirst)
                source.RemovePeerExpectation(target.RoutingId, targetEndpoint);
            if (terminalBeforeRouteLoss)
            {
                Assert.DoesNotContain(
                    DrainRecords(source),
                    record => record.OperationId == operation
                );
            }
            else
            {
                await completionReady.Task.WaitAsync(timeout);
                var completion = Assert.Single(
                    DrainRecords(source),
                    record =>
                        record.OperationId == operation && record.Kind == MeshRecordKind.Completion
                );
                Assert.Equal((int)RequestResult.NotConnected, completion.TerminalResult);
            }
        }
        else
        {
            await completionReady.Task.WaitAsync(timeout);
            var completion = Assert.Single(
                DrainRecords(source),
                record =>
                    record.OperationId == operation && record.Kind == MeshRecordKind.Completion
            );
            Assert.Equal((int)RequestResult.NotConnected, completion.TerminalResult);
        }
        Assert.Equal(1, Volatile.Read(ref replySubmissions));
        Assert.Equal(1, createTarget.CreateCount);
        if (ownerDisconnects)
            source.ConnectPeer(targetEndpoint, target.RoutingId);
        else
            target.ConnectPeer(sourceEndpoint, source.RoutingId);
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );
        Assert.Equal(1, Volatile.Read(ref replySubmissions));
        Assert.DoesNotContain(DrainRecords(source), record => record.OperationId == operation);
        Assert.Equal(1, createTarget.CreateCount);
    }

    public static IEnumerable<object[]> DurableSenderCases()
    {
        foreach (
            var operation in new[]
            {
                MeshOperationKind.ActorJoin,
                MeshOperationKind.ActorCreate,
                MeshOperationKind.UserSpotCreate,
                MeshOperationKind.UserSpotClose,
            }
        )
        foreach (var outcome in new[] { "absent", "withheld", "ready-after-submit" })
            yield return [(int)operation, outcome];
    }

    [Theory]
    [MemberData(nameof(DurableSenderCases))]
    public Task DurableSenderPreservesExhaustionCauseAndOriginalOperation(
        int operationKind,
        string scenario
    ) => RunDurableSenderCaseAsync((MeshOperationKind)operationKind, scenario);

    [Fact]
    public async Task DurableSenderActorJoinExpiresBeforeRouteWithoutPhysicalSubmission()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StatefulServiceRuntimeTests),
                nameof(DurableSenderActorJoinExpiresBeforeRouteWithoutPhysicalSubmission)
            )
        )
            return;

        await RunDurableSenderCaseAsync(MeshOperationKind.ActorJoin, "expired-before-route");
    }

    private static async Task RunDurableSenderCaseAsync(MeshOperationKind kind, string scenario)
    {
        var expiresBeforeRoute = scenario == "expired-before-route";
        var absentBeforeRoute = scenario == "absent";
        var connectsAfterSubmit = scenario == "ready-after-submit";
        var usesControllableClock = expiresBeforeRoute || absentBeforeRoute || connectsAfterSubmit;
        var clock = usesControllableClock ? new ControllableTimeProvider() : null;
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var countedContext = expiresBeforeRoute
            ? new MeshNodeShutdownSealTests.CanonicalRequestContext(native)
            : null;
        await using var source = new ZLinkManagedMeshNode(
            (IContext?)countedContext ?? native,
            "mesh",
            deadlineTimeProvider: clock,
            receivePollerFactory: expiresBeforeRoute || absentBeforeRoute
                ? () =>
                    new MeshNodeShutdownSealTests.CanonicalRequestPoller(
                        Systems.Zlink.Zlink.CreatePoller()
                    )
                : null
        );
        source.SetRoutingId(RoutingId.From("matrix-source"));
        var terminalCount = 0;
        await using var target = new ZLinkManagedMeshNode(
            native,
            "mesh",
            deadlineTimeProvider: clock,
            nativeTerminalReplySubmitOverride: reply =>
            {
                Interlocked.Increment(ref terminalCount);
                if (scenario != "withheld")
                    reply.Submit();
                return SubmitResult.Ok;
            }
        );
        target.SetRoutingId(RoutingId.From("matrix-target"));
        var suffix = Guid.NewGuid().ToString("N");
        var targetEndpoint = $"inproc://matrix-target-{suffix}";
        source.SetBind($"inproc://matrix-source-{suffix}");
        target.SetBind(targetEndpoint);
        var spot = (ZLinkManagedSpot)target.GetOrCreateSpot("matrix-spot", out _);
        var createTarget = new RecordingActorCreateOperationTarget("mesh");
        var spotTarget = new RecordingUserSpotOperationTarget();
        target.SetActorCreateOperationTarget(createTarget);
        target.SetUserSpotOperationTarget(spotTarget);
        source.ObserveSpotAuthority(
            target.RoutingId,
            spot.SpotId,
            spot.LifecycleGeneration,
            target.Status().LifecycleGeneration,
            spot.AuthorityOwnerGeneration,
            7
        );
        source.Start();
        target.Start();
        var defaultRequestDeadline =
            new Zlink.Framework.Runtime.Configuration.ZLinkFrameworkRegistration().DefaultRequestTimeout;
        var timeout = connectsAfterSubmit ? defaultRequestDeadline : TimeSpan.FromSeconds(2);
        var observationBound = TimeSpan.FromSeconds(5);
        // The terminal is published through the source operation lane; the spec bounds the
        // operation by its deadline but not how soon the terminal reaches this observer.
        var terminalObservationBound = defaultRequestDeadline;
        if (scenario == "withheld")
        {
            source.ConnectPeer(targetEndpoint, target.RoutingId);
            using var admissionBound = new CancellationTokenSource(defaultRequestDeadline);
            var route = source.ObservePeerRoute(target.RoutingId);
            while (route.ReadyGeneration == 0)
            {
                await route.Changed.WaitAsync(admissionBound.Token);
                route = source.ObservePeerRoute(target.RoutingId);
            }
        }

        var timeProvider = clock ?? TimeProvider.System;
        var deadline = checked(
            (ulong)timeProvider.GetUtcNow().Add(timeout).ToUnixTimeMilliseconds()
        );
        var started = timeProvider.GetTimestamp();
        var reservation = new ObjectReservationFence(
            "matrix-reservation",
            "matrix-store",
            11,
            13,
            target.RoutingId,
            target.Status().LifecycleGeneration,
            "matrix-owner",
            7,
            1
        );
        var operation = source.AllocateOperationId();
        var completed = new TaskCompletionSource<MeshReceiveRecord>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var targetReadyOrTerminal = new TaskCompletionSource<MeshReceiveRecord?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sourceTerminals = 0;
        source.SetCompletionHandlerCore(
            (record, parts) =>
            {
                if (record.OperationId != operation)
                    return false;
                targetReadyOrTerminal.TrySetResult(record);
                Interlocked.Increment(ref sourceTerminals);
                ZLinkMessageParts.DisposeAll(parts);
                completed.TrySetResult(record);
                return true;
            }
        );
        target.SetReadyHandler(domains =>
        {
            targetReadyOrTerminal.TrySetResult(null);
            return domains;
        });
        var submit = kind switch
        {
            MeshOperationKind.ActorJoin => source.TryRequestCanonicalActorJoin(
                new ZLinkBackendCanonicalActorJoinRequest(
                    new ZLinkBackendActorRef(source.RoutingId, "matrix-actor", 11),
                    source.Status().LifecycleGeneration,
                    13,
                    7,
                    false,
                    target.RoutingId,
                    spot.SpotId,
                    spot.LifecycleGeneration,
                    target.Status().LifecycleGeneration,
                    spot.AuthorityOwnerGeneration,
                    7,
                    "ZLinkFrameworkActorJoinRequest",
                    "application/json",
                    "{}"u8.ToArray()
                ),
                operation,
                timeout
            ),
            MeshOperationKind.ActorCreate => source.CreateActorRemote(
                target.RoutingId,
                "matrix-actor",
                "Sample.MatrixActor",
                reservation,
                new ZLinkCreationOperationId(
                    source.RoutingId,
                    source.Status().LifecycleGeneration,
                    41,
                    43
                ),
                deadline,
                operation,
                timeout
            ),
            MeshOperationKind.UserSpotCreate => source.CreateUserSpot(
                target.RoutingId,
                "matrix-user-spot",
                "Sample.MatrixSpot",
                reservation,
                deadline,
                operation,
                timeout
            ),
            MeshOperationKind.UserSpotClose => source.CloseUserSpot(
                target.RoutingId,
                new UserSpotCloseFence(
                    "matrix-user-spot",
                    11,
                    target.RoutingId,
                    target.Status().LifecycleGeneration,
                    13,
                    "matrix-store"
                ),
                deadline,
                operation,
                timeout
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        Assert.Equal(SubmitResult.Ok, submit);
        if (clock is not null)
        {
            // The pending operation owns its deadline before the target route is ready.
            Assert.Equal(0UL, source.ObservePeerRoute(target.RoutingId).ReadyGeneration);
            Assert.Equal(1, source.PendingOperationCount);
            if (expiresBeforeRoute || absentBeforeRoute)
            {
                clock.AdvanceMonotonic(timeout + TimeSpan.FromMilliseconds(1));
                source.SignalReceiveOwner();
            }
            else
            {
                // The operation keeps its full budget while the route becomes ready.
                source.ConnectPeer(targetEndpoint, target.RoutingId);
            }
        }

        var joins = 0;
        if (kind == MeshOperationKind.ActorJoin && (scenario == "withheld" || connectsAfterSubmit))
        {
            if (await targetReadyOrTerminal.Task.WaitAsync(observationBound) is { } terminal)
                Assert.Fail(
                    $"Operation {terminal.OperationId} completed with "
                        + $"{(RequestResult)terminal.TerminalResult} before target receipt."
                );
            var record = Assert.Single(
                DrainRecords(target),
                record => record.OperationKind == MeshOperationKind.ActorJoin
            );
            // Command 28 carries the correlation; the source lifecycle
            // remains a separate fence in that command's header.
            Assert.Equal(new MeshOperationId(0, operation.Low), record.OperationId);
            joins++;
            Assert.Equal(
                SubmitResult.Ok,
                record.ReplyJoin(ActorJoinResult.Accepted, Array.Empty<Message>())
            );
        }
        var completion = await completed.Task.WaitAsync(terminalObservationBound);
        Assert.Equal(operation, completion.OperationId);
        Assert.Equal(kind, completion.OperationKind);
        var expected = scenario switch
        {
            // §9: deadline before binding starts is still DeadlineExceeded.
            "absent" or "expired-before-route" => RequestResult.TimedOut,
            "withheld" => RequestResult.TimedOut,
            _ => RequestResult.Ok,
        };
        Assert.Equal((int)expected, completion.TerminalResult);
        if (expected != RequestResult.Ok)
        {
            var error = Assert.IsType<ZLinkFrameworkException>(
                ZLinkRequestFailureMapper.CreateCompletionException(expected, "matrix")
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        }
        else
            Assert.True(timeProvider.GetElapsedTime(started) < timeout);

        var executions = kind switch
        {
            MeshOperationKind.ActorJoin => joins,
            MeshOperationKind.ActorCreate => createTarget.CreateCount,
            MeshOperationKind.UserSpotCreate => spotTarget.CreateCount,
            _ => spotTarget.CloseCount,
        };
        var expectedExecutions = scenario == "absent" || expiresBeforeRoute ? 0 : 1;
        Assert.Equal(expectedExecutions, executions);
        Assert.Equal(expectedExecutions, Volatile.Read(ref terminalCount));
        Assert.Equal(1, Volatile.Read(ref sourceTerminals));
        if (countedContext is not null)
        {
            Assert.DoesNotContain(
                DrainRecords(target),
                record => record.OperationKind == MeshOperationKind.ActorJoin
            );
            Assert.Equal(0, Volatile.Read(ref countedContext.NativeRequests));
            Assert.Equal(0, source.PendingOperationCount);
        }
    }
}
