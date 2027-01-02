using System.Collections.Concurrent;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class RemoteBoundSessionOrderTests
{
    [Fact]
    public async Task Bound_reply_to_same_session_owner_completes_once_on_the_binding_lane()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From("local-owner"));
        node.SetBind($"inproc://local-owner-{Guid.NewGuid():N}");
        node.Start();
        var routedSchedulerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseRoutedScheduler = new ManualResetEventSlim();
        var routedSchedulerBlocker = Task.Factory.StartNew(
            () =>
            {
                routedSchedulerEntered.SetResult();
                releaseRoutedScheduler.Wait();
            },
            CancellationToken.None,
            TaskCreationOptions.None,
            node._routedSubmitScheduler.ExclusiveScheduler
        );
        await routedSchedulerEntered.Task;
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var delivered = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStream = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var order = new ConcurrentQueue<string>();
        var reserveCount = 0;
        var releaseCount = 0;
        var finishCount = 0;
        var terminal = default((RequestResult Result, uint FailureCode));
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 81, Low = 82 },
            BoundSessionTail = new() { SourceBindingGeneration = 9, SourceSessionSequence = 4 },
        };
        _ = node.RegisterBoundRequest(
            request,
            (frame, failure) =>
            {
                if (failure is not null)
                    delivered.TrySetException(failure);
                else
                    delivered.TrySetResult(Assert.IsType<byte[]>(frame));
                order.Enqueue("reply");
                return new ValueTask(releaseStream.Task);
            },
            lifetime.Token,
            reserveReply: () =>
            {
                Interlocked.Increment(ref reserveCount);
                order.Enqueue("reserve");
                return Task.CompletedTask;
            },
            releaseReplyReservation: () =>
            {
                Interlocked.Increment(ref releaseCount);
                released.TrySetResult();
            }
        );

        try
        {
            var accepted = await node.SubmitBoundReplyAsync(
                node.RoutingId,
                node.Status().LifecycleGeneration,
                "actor",
                new(request.Operation.High, request.Operation.Low),
                request.BoundSessionTail,
                () => [5, 6],
                parts =>
                {
                    finishCount++;
                    terminal = ZLinkManagedMeshNode.ResolveReplyTerminal(
                        parts,
                        RequestResult.Ok,
                        0
                    );
                    order.Enqueue("finish");
                    return SubmitResult.Ok;
                },
                lifetime.Token
            );

            Assert.Equal(SubmitResult.Ok, accepted);
            Assert.Equal(RequestResult.Ok, terminal.Result);
            Assert.Equal(new byte[] { 5, 6 }, await delivered.Task.WaitAsync(lifetime.Token));
            Assert.Equal(new[] { "reserve", "reply", "finish" }, order.ToArray());
            order.Enqueue("push");
            Assert.Equal(new[] { "reserve", "reply", "finish", "push" }, order.ToArray());
            releaseStream.TrySetResult();
            await released.Task.WaitAsync(lifetime.Token);
            Assert.Equal(1, reserveCount);
            Assert.Equal(1, Volatile.Read(ref releaseCount));
            Assert.Equal(1, finishCount);
        }
        finally
        {
            releaseStream.TrySetResult();
            releaseRoutedScheduler.Set();
            await routedSchedulerBlocker;
        }
    }

    [Fact]
    public async Task Non_ok_core_completion_keeps_local_reply_reservation_until_delivery_finishes()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "local-reply-non-ok");
        node.SetRoutingId(RoutingId.From("local-reply-non-ok"));
        node.SetBind($"inproc://local-reply-non-ok-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var delivered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDelivery = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCount = 0;
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 91, Low = 92 },
            BoundSessionTail = new() { SourceBindingGeneration = 15, SourceSessionSequence = 11 },
        };
        _ = node.RegisterBoundRequest(
            request,
            (_, _) =>
            {
                delivered.TrySetResult();
                return new ValueTask(releaseDelivery.Task);
            },
            lifetime.Token,
            reserveReply: static () => Task.CompletedTask,
            releaseReplyReservation: () =>
            {
                Interlocked.Increment(ref releaseCount);
                released.TrySetResult();
            }
        );

        try
        {
            var result = await node.SubmitBoundReplyAsync(
                node.RoutingId,
                node.Status().LifecycleGeneration,
                "actor",
                new(request.Operation.High, request.Operation.Low),
                request.BoundSessionTail,
                () => [5, 6],
                static _ => SubmitResult.NotConnected,
                lifetime.Token
            );

            Assert.Equal(SubmitResult.NotConnected, result);
            await delivered.Task.WaitAsync(lifetime.Token);
            Assert.Equal(0, Volatile.Read(ref releaseCount));
            releaseDelivery.TrySetResult();
            await released.Task.WaitAsync(lifetime.Token);
            Assert.Equal(1, Volatile.Read(ref releaseCount));
        }
        finally
        {
            releaseDelivery.TrySetResult();
        }
    }

    [Fact]
    public async Task Bound_reply_to_local_owner_with_ended_request_releases_its_slot_once()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From("local-expired-owner"));
        node.SetBind($"inproc://local-expired-owner-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var reserveStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCount = 0;
        var finishCount = 0;
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 83, Low = 84 },
            BoundSessionTail = new() { SourceBindingGeneration = 10, SourceSessionSequence = 5 },
        };
        _ = node.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            lifetime.Token,
            reserveReply: () =>
            {
                reserveStarted.TrySetResult();
                return Task.Delay(Timeout.InfiniteTimeSpan, lifetime.Token);
            },
            releaseReplyReservation: () =>
            {
                Interlocked.Increment(ref releaseCount);
                released.TrySetResult();
            }
        );

        var submit = node.SubmitBoundReplyAsync(
                node.RoutingId,
                node.Status().LifecycleGeneration,
                "actor",
                new(request.Operation.High, request.Operation.Low),
                request.BoundSessionTail,
                () => [7, 8],
                parts =>
                {
                    Assert.Empty(parts);
                    Interlocked.Increment(ref finishCount);
                    return SubmitResult.Ok;
                },
                CancellationToken.None
            )
            .AsTask();
        await reserveStarted.Task.WaitAsync(lifetime.Token);
        lifetime.Cancel();
        await released.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(SubmitResult.Ok, await submit.WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(1, Volatile.Read(ref releaseCount));
        Assert.Equal(1, finishCount);
    }

    [Fact]
    public async Task Local_reply_reservation_cancellation_delivers_unavailable_once()
    {
        await Local_reply_reservation_failure_delivers_unavailable_once(cancelReservation: true);
    }

    [Fact]
    public async Task Local_reply_reservation_exception_delivers_unavailable_once()
    {
        await Local_reply_reservation_failure_delivers_unavailable_once(cancelReservation: false);
    }

    private static async Task Local_reply_reservation_failure_delivers_unavailable_once(
        bool cancelReservation
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "local-reply-reservation-failure");
        node.SetRoutingId(RoutingId.From("local-reply-reservation-failure"));
        node.SetBind($"inproc://local-reply-reservation-failure-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var reservationCancellation = new CancellationTokenSource();
        using var testTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var reserveStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var terminal = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var delivery = new TaskCompletionSource<Exception?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var deliveryCount = 0;
        var finishCount = 0;
        _ = node.RegisterBoundRequest(
            new Pb.ActorRequest
            {
                Operation = new() { High = 101, Low = cancelReservation ? 1UL : 2UL },
                BoundSessionTail = new()
                {
                    SourceBindingGeneration = 21,
                    SourceSessionSequence = cancelReservation ? 1UL : 2UL,
                },
            },
            static (_, _) => ValueTask.CompletedTask,
            lifetime.Token,
            reserveReply: () =>
            {
                reserveStarted.TrySetResult();
                return cancelReservation
                    ? Task.Delay(Timeout.InfiniteTimeSpan, reservationCancellation.Token)
                    : Task.FromException(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Reply reservation failed."
                        )
                    );
            },
            releaseReplyReservation: static () => { }
        );
        var observe = node.ObserveActorReplyAsync(
            1,
            bound: true,
            new ValueTask<IReadOnlyList<Message>>(terminal.Task),
            Task.CompletedTask,
            (frame, failure) =>
            {
                Assert.Null(frame);
                Interlocked.Increment(ref deliveryCount);
                delivery.TrySetResult(failure);
                return ValueTask.CompletedTask;
            },
            node.MatchBoundReply(
                new Pb.BoundSessionReply
                {
                    Operation = new() { High = 101, Low = cancelReservation ? 1UL : 2UL },
                    SourceBindingGeneration = 21,
                    SourceSessionSequence = cancelReservation ? 1UL : 2UL,
                }
            )
        );

        var accepted = node.SubmitBoundReplyAsync(
            node.RoutingId,
            node.Status().LifecycleGeneration,
            "actor",
            new(101, cancelReservation ? 1UL : 2UL),
            new()
            {
                SourceBindingGeneration = 21,
                SourceSessionSequence = cancelReservation ? 1UL : 2UL,
            },
            static () => [1],
            parts =>
            {
                Interlocked.Increment(ref finishCount);
                var resolved = ZLinkManagedMeshNode.ResolveReplyTerminal(
                    parts,
                    RequestResult.Ok,
                    0
                );
                if (
                    resolved.FailureCode
                    == (uint)
                        ZLinkRequestFailureMapper.TargetFailureCode(
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                "Unavailable."
                            )
                        )
                )
                    terminal.TrySetException(
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "The bound session reply route closed before submission."
                        )
                    );
                else
                    terminal.TrySetResult([]);
                return SubmitResult.Ok;
            },
            testTimeout.Token
        );
        await reserveStarted.Task.WaitAsync(testTimeout.Token);
        if (cancelReservation)
            reservationCancellation.Cancel();

        Assert.Equal(SubmitResult.Ok, await accepted);
        await observe.WaitAsync(testTimeout.Token);
        var deliveredFailure = await delivery.Task.WaitAsync(testTimeout.Token);
        Assert.IsType<ZLinkFrameworkException>(deliveredFailure);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ((ZLinkFrameworkException)deliveredFailure!).Kind
        );
        Assert.Equal(1, Volatile.Read(ref deliveryCount));
        Assert.Equal(1, Volatile.Read(ref finishCount));
    }

    [Fact]
    public async Task Local_reply_releases_its_reservation_when_an_earlier_56_removed_the_request()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "local-reply-after-56");
        node.SetRoutingId(RoutingId.From("local-reply-after-56"));
        node.SetBind($"inproc://local-reply-after-56-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource();
        using var testTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var localReservationStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowLocalReservation = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reserveCount = 0;
        var slotCount = 0;
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 87, Low = 88 },
            BoundSessionTail = new() { SourceBindingGeneration = 12, SourceSessionSequence = 8 },
        };
        var pending = node.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            lifetime.Token,
            reserveReply: () =>
            {
                Interlocked.Increment(ref slotCount);
                if (Interlocked.Increment(ref reserveCount) == 2)
                {
                    localReservationStarted.TrySetResult();
                    return allowLocalReservation.Task;
                }
                return Task.CompletedTask;
            },
            releaseReplyReservation: () => Interlocked.Decrement(ref slotCount)
        );
        var rowReservation = await pending.ReserveReplyAsync(relocationRow: true);
        Assert.NotNull(rowReservation);
        var finishCount = 0;
        var submit = Task.Run(async () =>
            await node.SubmitBoundReplyAsync(
                node.RoutingId,
                node.Status().LifecycleGeneration,
                "actor",
                new(request.Operation.High, request.Operation.Low),
                request.BoundSessionTail,
                () => [9],
                parts =>
                {
                    Assert.Empty(parts);
                    Interlocked.Increment(ref finishCount);
                    return SubmitResult.Ok;
                },
                CancellationToken.None
            )
        );
        await localReservationStarted.Task.WaitAsync(testTimeout.Token);

        Assert.True(node.RemoveBoundRequest(pending, releaseReplyReservations: false));
        pending.ReleaseRelocationReplyReservations();
        allowLocalReservation.TrySetResult();
        Assert.Equal(SubmitResult.Ok, await submit.WaitAsync(testTimeout.Token));

        Assert.Equal(1, finishCount);
        Assert.Equal(0, Volatile.Read(ref slotCount));
        Assert.Equal("push", await AdmitPushAsync());

        ValueTask<string> AdmitPushAsync() =>
            Volatile.Read(ref slotCount) == 0
                ? ValueTask.FromResult("push")
                : ValueTask.FromException<string>(
                    new InvalidOperationException("Reply lane stayed held.")
                );
    }

    [Fact]
    public async Task Cancelled_reply_reservation_releases_after_the_request_was_removed()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "cancelled-reply-reservation");
        using var cancellation = new CancellationTokenSource();
        using var testTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var reserveStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowReservationCompletion = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var slotCount = 0;
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 89, Low = 90 },
            BoundSessionTail = new() { SourceBindingGeneration = 13, SourceSessionSequence = 9 },
        };
        var pending = node.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            CancellationToken.None,
            reserveReply: () =>
            {
                Interlocked.Increment(ref slotCount);
                reserveStarted.TrySetResult();
                return allowReservationCompletion.Task;
            },
            releaseReplyReservation: () => Interlocked.Decrement(ref slotCount)
        );
        var reserve = Task.Run(() =>
            node.ReserveBoundReplyAsync(
                new(request.Operation.High, request.Operation.Low),
                cancellation.Token
            )
        );
        await reserveStarted.Task.WaitAsync(testTimeout.Token);
        Assert.True(node.RemoveBoundRequest(pending, releaseReplyReservations: false));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await reserve.WaitAsync(testTimeout.Token)
        );

        Assert.Equal(0, Volatile.Read(ref slotCount));
        Assert.Equal("push", await AdmitPushAsync());
        allowReservationCompletion.TrySetResult();

        ValueTask<string> AdmitPushAsync() =>
            Volatile.Read(ref slotCount) == 0
                ? ValueTask.FromResult("push")
                : ValueTask.FromException<string>(
                    new InvalidOperationException("Reply lane stayed held.")
                );
    }

    [Fact]
    public async Task Completed_request_rejects_relocation_reservation_from_stale_pending_reference()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "completed-reply-reservation");
        var reserveCount = 0;
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 90, Low = 91 },
            BoundSessionTail = new() { SourceBindingGeneration = 14, SourceSessionSequence = 10 },
        };
        var pending = node.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            CancellationToken.None,
            reserveReply: () =>
            {
                Interlocked.Increment(ref reserveCount);
                return Task.CompletedTask;
            },
            releaseReplyReservation: static () => { }
        );

        Assert.True(node.RemoveBoundRequest(pending, releaseReplyReservations: false));
        pending.ReleaseRelocationReplyReservations();
        Assert.Null(await pending.ReserveReplyAsync(relocationRow: true));
        Assert.Equal(0, Volatile.Read(ref reserveCount));
    }

    [Fact]
    public async Task Duplicate_reply_relay_releases_only_its_own_reservation()
    {
        var slotCount = 0;
        var reserveCount = 0;
        var firstRelayStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowFirstRelay = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var pending = new ZLinkManagedMeshNode.PendingBoundRequest(
            new(3, 4),
            5,
            6,
            static (_, _) => ValueTask.CompletedTask,
            () =>
            {
                Interlocked.Increment(ref slotCount);
                if (Interlocked.Increment(ref reserveCount) == 2)
                {
                    firstRelayStarted.TrySetResult();
                    return allowFirstRelay.Task;
                }
                return Task.CompletedTask;
            },
            () => Interlocked.Decrement(ref slotCount)
        );

        var row = await pending.ReserveReplyAsync(relocationRow: true);
        var firstRelay = Task.Run(() => pending.ReserveReplyAsync());
        await firstRelayStarted.Task;
        var duplicateRelay = await pending.ReserveReplyAsync();
        duplicateRelay!.Release();
        Assert.Equal(2, slotCount);

        pending.ReleaseRelocationReplyReservations();
        Assert.Equal(1, slotCount);
        allowFirstRelay.TrySetResult();
        var firstReservation = await firstRelay;
        firstReservation!.Release();
        row!.Release();
        Assert.Equal(0, slotCount);
    }

    [Fact]
    public async Task Bound_reply_to_local_owner_without_pending_request_only_finishes_core_request()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From("local-unmatched-owner"));
        node.SetBind($"inproc://local-unmatched-owner-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var finishCount = 0;
        var terminal = default((RequestResult Result, uint FailureCode));

        var accepted = await node.SubmitBoundReplyAsync(
            node.RoutingId,
            node.Status().LifecycleGeneration,
            "actor",
            new(85, 86),
            new() { SourceBindingGeneration = 11, SourceSessionSequence = 6 },
            () => throw new InvalidOperationException("An unmatched reply must be dropped."),
            parts =>
            {
                Interlocked.Increment(ref finishCount);
                terminal = ZLinkManagedMeshNode.ResolveReplyTerminal(parts, RequestResult.Ok, 0);
                return SubmitResult.Ok;
            },
            lifetime.Token
        );

        Assert.Equal(SubmitResult.Ok, accepted);
        Assert.Equal(RequestResult.Ok, terminal.Result);
        Assert.Equal(1, finishCount);
    }

    [Fact]
    public async Task Saved_reply_releases_binding_lane_before_relay_ack_for_push_and_close()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "local-reply-before-ack");
        node.SetRoutingId(RoutingId.From("local-reply-before-ack"));
        node.SetBind($"inproc://local-reply-before-ack-{Guid.NewGuid():N}");
        node.Start();
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var binding = new ZLinkManagedMeshNode.BoundSessionOrderKey(
            "actor",
            node.RoutingId,
            RoutingId.From("session"),
            7UL
        );
        using var relay = new ZLinkManagedMeshNode.BindingRelay(binding);
        var order = new ConcurrentQueue<string>();
        var replyStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        var reply = node.ScheduleBindingSubmissionAsync(
            binding,
            async token =>
            {
                order.Enqueue("reply");
                replyStarted.TrySetResult();
                await relay.Submitted.Task.WaitAsync(token);
            },
            lifetime.Token
        );
        await replyStarted.Task.WaitAsync(lifetime.Token);
        relay.Submitted.TrySetResult();

        await node.ScheduleBindingSubmissionAsync(
            binding,
            _ =>
            {
                order.Enqueue("push");
                return ValueTask.CompletedTask;
            },
            lifetime.Token
        );
        await node.ScheduleBindingSubmissionAsync(
            binding,
            _ =>
            {
                order.Enqueue("close");
                return ValueTask.CompletedTask;
            },
            lifetime.Token
        );
        await reply.WaitAsync(lifetime.Token);

        Assert.False(relay.Finished);
        Assert.Equal(new[] { "reply", "push", "close" }, order.ToArray());
    }

    [Fact]
    public async Task Disconnected_session_consumes_the_core_terminal_once()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = new ZLinkManagedMeshNode(context, "mesh");
        owner.SetRoutingId(RoutingId.From("owner"));
        owner.SetBind($"inproc://owner-{Guid.NewGuid():N}");
        owner.Start();
        var completions = 0;
        var accepted = owner.SubmitBoundReply(
            RoutingId.From("disconnected"),
            1,
            "actor",
            new(71, 72),
            new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
            () => [5],
            parts =>
            {
                completions++;
                var terminal = ZLinkManagedMeshNode.ResolveReplyTerminal(
                    parts,
                    RequestResult.Ok,
                    0
                );
                Assert.NotEqual(RequestResult.Ok, terminal.Result);
                return SubmitResult.NotConnected;
            },
            CancellationToken.None
        );
        Assert.Equal(SubmitResult.Ok, accepted);
        Assert.Equal(1, completions);
    }

    [Fact]
    public void Core_acknowledgement_is_valid_only_for_a_bound_actor_request() => VerifyAck();

    private static void VerifyAck()
    {
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
            42,
            RequestResult.Ok,
            0,
            null,
            Pb.MeshOperationKind.ActorRequest,
            ZLinkServiceWireCodec.BoundSessionRepliedTail()
        );
        Assert.Equal(Convert.FromHexString("a2010a082a1001220442020a00"), head);
        using var record = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                [record],
                out var terminal,
                out var view,
                Pb.MeshOperationKind.ActorRequest,
                boundRequest: true
            )
        );
        Assert.True(terminal.BoundSessionReplied);
        Assert.False(view.HasPayload);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                [record],
                out _,
                out _,
                Pb.MeshOperationKind.ActorRequest
            )
        );
        Assert.False(ZLinkServiceWireCodec.TryDecodeInstanceSpotReply([record], out _, out _));
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    public async Task Core_terminal_and_remote_result_complete_once(
        bool ackFirst,
        bool cancel,
        bool expire
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var session = new ZLinkManagedMeshNode(context, "mesh");
        await using var owner = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        var endpoint = $"inproc://session-{suffix}";
        var remote = $"inproc://owner-{suffix}";
        session.SetRoutingId(RoutingId.From("session"));
        owner.SetRoutingId(RoutingId.From("owner"));
        session.SetBind(endpoint);
        owner.SetBind(remote);
        owner.ConnectPeer(endpoint, session.RoutingId);
        session.ConnectPeer(remote, owner.RoutingId);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        session.SetBoundSessionSendHandler(
            (_, _, _) =>
            {
                drained.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        session.Start();
        owner.Start();
        while (session.Status().AdmittedPeerCount != 1 || owner.Status().AdmittedPeerCount != 1)
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
        var time = new ControllableTimeProvider();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(1), time);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 9, Low = 7 },
            BoundSessionTail = new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
        };
        var frames = new List<byte[]>();
        ValueTask Deliver(byte[]? frame, Exception? failure)
        {
            Assert.Null(failure);
            frames.Add(Assert.IsType<byte[]>(frame));
            return ValueTask.CompletedTask;
        }
        var pending = session.RegisterBoundRequest(request, Deliver, lifetime.Token);
        Task AcceptAckAsync()
        {
            var head = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                42,
                RequestResult.Ok,
                0,
                null,
                Pb.MeshOperationKind.ActorRequest,
                ZLinkServiceWireCodec.BoundSessionRepliedTail()
            );
            return session.ObserveActorReplyAsync(
                42,
                true,
                ValueTask.FromResult<IReadOnlyList<Message>>([
                    ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head),
                ]),
                Task.CompletedTask,
                Deliver,
                pending
            );
        }
        if (ackFirst)
        {
            await AcceptAckAsync();
            Assert.Empty(frames);
        }
        if (cancel)
            lifetime.Cancel();
        if (expire)
            time.Advance(TimeSpan.FromSeconds(1));
        var completed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.Equal(
            SubmitResult.Ok,
            owner.SubmitBoundReply(
                session.RoutingId,
                session.Status().LifecycleGeneration,
                "actor",
                new(9, 7),
                request.BoundSessionTail,
                () => [5, 6],
                parts =>
                {
                    Assert.Empty(parts);
                    completed.SetResult();
                    return SubmitResult.Ok;
                },
                token
            )
        );
        await completed.Task.WaitAsync(token);
        await owner.SendBoundSessionDirectAsync(
            session.RoutingId,
            BoundSessionSendFixture.Record(
                "actor",
                1,
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                41,
                51,
                5
            ),
            [42],
            token,
            default
        );
        await drained.Task.WaitAsync(token);
        if (!ackFirst)
            await AcceptAckAsync();
        if (cancel || expire)
            Assert.Empty(frames);
        else
            Assert.Equal(new byte[] { 5, 6 }, Assert.Single(frames));
        Assert.False(session.RemoveBoundRequest(pending, releaseReplyReservations: true));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Operation_and_both_session_counters_fence_the_result(bool cancel)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session");
        using var lifetime = new CancellationTokenSource();
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 9, Low = 7 },
            BoundSessionTail = new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
        };
        var pending = node.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            lifetime.Token
        );
        var reply = Pb
            .ServiceRecord.Parser.ParseFrom(
                Convert.FromHexString("c203150a0b0909000000000000001007100518032067280a")
            )
            .BoundSessionReply;
        Assert.Same(pending, node.MatchBoundReply(reply));
        reply.SourceBindingGeneration++;
        Assert.Null(node.MatchBoundReply(reply));
        reply.SourceBindingGeneration--;
        reply.SourceSessionSequence++;
        Assert.Null(node.MatchBoundReply(reply));
        reply.SourceSessionSequence--;
        reply.Operation.Low++;
        Assert.Null(node.MatchBoundReply(reply));
        reply.Operation.Low--;

        if (cancel)
            lifetime.Cancel();
        if (cancel)
            Assert.False(node.RemoveBoundRequest(pending, releaseReplyReservations: true));
        else
            Assert.True(node.RemoveBoundRequest(pending, releaseReplyReservations: true));
        Assert.False(node.RemoveBoundRequest(pending, releaseReplyReservations: true));
        Assert.Null(node.MatchBoundReply(reply));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Target_relay_completes_once_after_the_source_has_disposed(bool acknowledged)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var session = new ZLinkManagedMeshNode(context, "mesh");
        await using var target = new ZLinkManagedMeshNode(context, "mesh");
        session.SetRoutingId(RoutingId.From("session"));
        target.SetRoutingId(RoutingId.From("target"));
        var suffix = Guid.NewGuid().ToString("N");
        var sessionAddress = $"inproc://session-{suffix}";
        var targetAddress = $"inproc://target-{suffix}";
        session.SetBind(sessionAddress);
        target.SetBind(targetAddress);
        session.ConnectPeer(targetAddress, target.RoutingId);
        target.ConnectPeer(sessionAddress, session.RoutingId);
        var operation = session.AllocateOperationId();
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "owner",
            1,
            RoutingId.From("session"),
            operation.High
        );
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = operation.High, Low = operation.Low },
            BoundSessionTail = new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
        };
        var frames = new List<byte[]>();
        using var lifetime = new CancellationTokenSource();
        session.SetLocalRequestSourceFence(source);
        session.SetRelocationReplyRelayTarget(
            new ZLinkRelocationReplyTarget(
                (record, parts) => session.TryCompleteRelocationReply(record, parts, source)
            )
        );
        var push = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        session.SetBoundSessionSendHandler(
            (_, _, frame) =>
            {
                frames.Add(frame);
                push.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        session.Start();
        target.Start();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        while (target.Status().AdmittedPeerCount != 1 || session.Status().AdmittedPeerCount != 1)
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
        var failures = new List<Exception>();
        var pending = session.RegisterBoundRequest(
            request,
            (packet, failure) =>
            {
                if (failure is not null)
                    failures.Add(failure);
                else
                    frames.Add(Assert.IsType<byte[]>(packet));
                return ValueTask.CompletedTask;
            },
            lifetime.Token
        );
        // The source holds only the Core reply handle. The target owns the
        // accepted operation and completes directly against the Session node.
        var route = new ZLinkBackendActorRouteContext(
            operation,
            0,
            1,
            1,
            1,
            ReplyRequestId: operation.Low,
            ReplyFlags: 1,
            IsBoundSessionRoute: true,
            BoundSession: request.BoundSessionTail
        );
        var actor = new ZLinkBackendActorRef(RoutingId.From("retiring-owner"), "actor", 1);
        foreach (var destination in new[] { RoutingId.From("middle"), target.RoutingId })
        {
            var next = new ZLinkBackendActorRef(destination, actor.ActorId, actor.Generation + 1);
            var hop = new ZLinkActorMessageFollowRoute(
                actor,
                next,
                "mesh",
                route.TargetNodeGeneration,
                route.TargetNodeGeneration + 1,
                route.AuthorityOwnerGeneration,
                route.AuthorityOwnerGeneration + 1,
                route.OwnerLeaseGeneration,
                route.OwnerLeaseGeneration + 1,
                new ZLinkActorMessageFollowLease(TimeProvider.System, TimeSpan.FromSeconds(5))
            );
            route = ZLinkActorMessageFollower.AdvanceRoute(hop, route, operation.Low, 1);
            Assert.True(route.IsBoundSessionRoute);
            Assert.Same(request.BoundSessionTail, route.BoundSession);
            Assert.Equal(operation, route.OperationId);
            actor = next;
        }
        Assert.Equal(2, route.MessageFollowHopCount);
        var core = new TaskCompletionSource<IReadOnlyList<Message>>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var observed = session.ObserveActorReplyAsync(
            operation.Low,
            true,
            new ValueTask<IReadOnlyList<Message>>(core.Task),
            Task.CompletedTask,
            pending.Deliver,
            pending
        );
        await using (var oldOwner = new ZLinkManagedMeshNode(context, "mesh"))
        {
            oldOwner.SetRoutingId(RoutingId.From("retiring-owner"));
            oldOwner.SetBind($"inproc://source-{suffix}");
            oldOwner.ConnectPeer(sessionAddress, session.RoutingId);
            session.ConnectPeer($"inproc://source-{suffix}", oldOwner.RoutingId);
            oldOwner.Start();
            while (oldOwner.Status().AdmittedPeerCount == 0)
            {
                token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
            var captured = new ZLinkActorHandoffFrame(
                default,
                [],
                1,
                [],
                [],
                11,
                1,
                [],
                [],
                1,
                RouteContext: route,
                RequestSource: source,
                RelocationReplyRouteId: route.ReplyRequestId
            )
            {
                BoundTerminal = parts =>
                {
                    Assert.Empty(parts);
                    var head = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                        operation.Low,
                        RequestResult.Ok,
                        0,
                        null,
                        Pb.MeshOperationKind.ActorRequest,
                        ZLinkServiceWireCodec.BoundSessionRepliedTail()
                    );
                    core.SetResult([ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head)]);
                    return SubmitResult.Ok;
                },
            };
            Assert.Empty(frames);
            Assert.False(core.Task.IsCompleted);
            if (acknowledged)
            {
                ZLinkActorHandoffFrames.CompleteBoundRequests([captured]);
                await observed.WaitAsync(token);
                Assert.Empty(failures);
            }
        }
        if (!acknowledged)
        {
            core.SetException(
                new ZlinkRequestException(ZlinkRequestException.ErrorCode.NotConnected)
            );
            await observed.WaitAsync(token);
            Assert.Single(failures);
        }
        Assert.Empty(frames);
        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            route.OperationId,
            route.ReplyRequestId,
            new(4, 7),
            target.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "owner",
                2,
                target.RoutingId,
                target.Status().LifecycleGeneration,
                "store"
            ),
            1,
            1,
            (uint)RequestResult.Ok,
            default
        );
        using var row = new ZLinkManagedMeshNode.BindingRelay(
            new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", session.RoutingId, default, 5)
        );
        using var frame = Message.From(new byte[] { 7, 8 });
        var result = target
            .RelayRelocationReplyAsync(
                session.RoutingId,
                relay,
                source,
                [frame],
                TimeSpan.FromSeconds(10),
                token,
                row
            )
            .AsTask();
        await row.Submitted.Task.WaitAsync(token);
        await target.SendBoundSessionDirectAsync(
            session.RoutingId,
            BoundSessionSendFixture.Record(
                "actor",
                1,
                target.RoutingId,
                target.Status().LifecycleGeneration,
                41,
                51,
                5
            ),
            [9],
            token,
            default
        );
        await push.Task.WaitAsync(token);
        Assert.Equal(source, (await result.WaitAsync(token)).RequestSource);
        if (acknowledged)
            Assert.Equal(new byte[] { 7, 8 }, frames[0]);
        Assert.Equal(new byte[] { 9 }, frames[^1]);
        Assert.Equal(acknowledged ? 2 : 1, frames.Count);
        Assert.Equal(acknowledged ? 0 : 1, failures.Count);
    }

    [Fact]
    public async Task Failed_relay_reservation_does_not_enter_target_or_consume_caller_payload()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var session = new ZLinkManagedMeshNode(context, "relay-reservation-failure");
        await using var owner = new ZLinkManagedMeshNode(context, "relay-reservation-failure");
        session.SetRoutingId(RoutingId.From("relay-reservation-session"));
        owner.SetRoutingId(RoutingId.From("relay-reservation-owner"));
        var suffix = Guid.NewGuid().ToString("N");
        var sessionAddress = $"inproc://relay-reservation-session-{suffix}";
        var ownerAddress = $"inproc://relay-reservation-owner-{suffix}";
        session.SetBind(sessionAddress);
        owner.SetBind(ownerAddress);
        session.ConnectPeer(ownerAddress, owner.RoutingId);
        owner.ConnectPeer(sessionAddress, session.RoutingId);

        var operation = session.AllocateOperationId();
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            "session-owner",
            1,
            session.RoutingId,
            session.Status().LifecycleGeneration
        );
        session.SetLocalRequestSourceFence(source);
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = operation.High, Low = operation.Low },
            BoundSessionTail = new() { SourceBindingGeneration = 5, SourceSessionSequence = 3 },
        };
        var reservationEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var relayCount = 0;
        session.RegisterBoundRequest(
            request,
            static (_, _) => ValueTask.CompletedTask,
            CancellationToken.None,
            reserveReply: () =>
            {
                reservationEntered.TrySetResult();
                return Task.FromException(new ObjectDisposedException("reply reservation"));
            },
            releaseReplyReservation: static () => { }
        );
        session.SetRelocationReplyRelayTarget(
            new ZLinkRelocationReplyTarget(
                (_, _) =>
                {
                    Interlocked.Increment(ref relayCount);
                    return new ZLinkRelocationReplyCompletion(
                        ZLinkRelocationReplyCompletionState.TerminalReceived,
                        source,
                        null
                    );
                }
            )
        );
        session.Start();
        owner.Start();
        using var setupDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (session.Status().AdmittedPeerCount != 1 || owner.Status().AdmittedPeerCount != 1)
        {
            setupDeadline.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        var relay = new ZLinkServiceWireCodec.ReplyRelayRecord(
            operation,
            operation.Low,
            new(4, 7),
            owner.Status().LifecycleGeneration,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "owner",
                2,
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                "store"
            ),
            1,
            1,
            (uint)RequestResult.Ok,
            default
        );
        using var payload = Message.From("reply payload");
        using var cancellation = new CancellationTokenSource();
        var send = owner
            .RelayRelocationReplyAsync(
                session.RoutingId,
                relay,
                source,
                [payload],
                TimeSpan.FromMinutes(1),
                cancellation.Token
            )
            .AsTask();

        await reservationEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            send.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(0, Volatile.Read(ref relayCount));
        Assert.False(MessageTestAssertions.IsDisposed(payload));
    }

    [Theory]
    [InlineData(56, 36)]
    [InlineData(56, 54)]
    [InlineData(36, 56)]
    [InlineData(33, 42)]
    [InlineData(33, 36)]
    [InlineData(33, 54)]
    [InlineData(42, 56)]
    public async Task Blocked_submission_orders_only_its_binding(int first, int second)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "order");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>();
        var head = node.ScheduleBindingSubmissionAsync(
            new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 1UL),
            async token =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(token);
                order.Add(first);
            },
            CancellationToken.None
        );
        try
        {
            await entered.Task;
            var tail = node.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 1UL),
                _ =>
                {
                    order.Add(second);
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            await node.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 2UL),
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.False(tail.IsCompleted);
            Assert.Empty(order);
            release.SetResult();
            await Task.WhenAll(head, tail);
            Assert.Equal(new[] { first, second }, order);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(36)]
    [InlineData(54)]
    [InlineData(56)]
    public async Task Reply_relay_reserves_after_prior_binding_record(int priorCommand)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "reply-order");
        await using var owner = new ZLinkManagedMeshNode(context, "reply-order");
        var suffix = Guid.NewGuid().ToString("N");
        var sessionAddress = $"inproc://session-{suffix}";
        var ownerAddress = $"inproc://owner-{suffix}";
        node.SetRoutingId(RoutingId.From("session"));
        owner.SetRoutingId(RoutingId.From("owner"));
        node.SetBind(sessionAddress);
        owner.SetBind(ownerAddress);
        node.ConnectPeer(ownerAddress, owner.RoutingId);
        owner.ConnectPeer(sessionAddress, node.RoutingId);
        using var lifetime = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = lifetime.Token;
        var order = new ConcurrentQueue<int>();
        var relayed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.SetRelocationReplyRelayTarget(new OrderedReplyRelayTarget(() => relayed.SetResult()));
        node.SetBoundSessionSendHandler((_, _, _) => Record(36));
        node.SetBoundSessionCloseHandler((_, _) => Record(54));
        var request = new Pb.ActorRequest
        {
            Operation = new() { High = 9, Low = (ulong)priorCommand },
            BoundSessionTail = new()
            {
                SourceSessionRid = Google.Protobuf.ByteString.CopyFrom(
                    RoutingId.From("session").ToBytes()
                ),
                SourceBindingGeneration = 5,
                SourceSessionSequence = 3,
            },
        };
        node.RegisterBoundRequest(
            request,
            (_, _) => Record(56),
            token,
            () =>
            {
                order.Enqueue(33);
                return Task.CompletedTask;
            }
        );
        node.Start();
        owner.Start();
        while (node.Status().AdmittedPeerCount != 1 || owner.Status().AdmittedPeerCount != 1)
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.SetBoundSessionReplacedNotificationHandler((_, _) => received.TrySetResult());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var blocker = Task.Factory.StartNew(
            () =>
            {
                entered.SetResult();
                release.Wait(token);
            },
            token,
            TaskCreationOptions.None,
            node._routedSubmitScheduler.ExclusiveScheduler
        );
        Task close = Task.CompletedTask;
        try
        {
            await entered.Task.WaitAsync(token);
            if (priorCommand == 36)
            {
                var send = BoundSessionSendFixture.Record(
                    "actor",
                    1,
                    owner.RoutingId,
                    owner.Status().LifecycleGeneration,
                    41,
                    51,
                    5
                );
                await owner.SendBoundSessionDirectAsync(
                    node.RoutingId,
                    send,
                    [42],
                    token,
                    sessionRid: RoutingId.From("session")
                );
            }
            else if (priorCommand == 54)
            {
                var command = new Pb.BoundSessionClose
                {
                    Correlation = 41,
                    ActorId = "actor",
                    ActorObjectGeneration = 1,
                    Session = ZLinkServiceWireCodec.ToWireRetiredSessionFence(
                        node.RoutingId,
                        node.Status().LifecycleGeneration,
                        "owner",
                        17,
                        RoutingId.From("session"),
                        5
                    ),
                };
                close = owner
                    .CloseBoundSessionAsync(command, TimeSpan.FromSeconds(5), token)
                    .AsTask();
            }
            else
            {
                Assert.Equal(
                    SubmitResult.Ok,
                    owner.SubmitBoundReply(
                        node.RoutingId,
                        node.Status().LifecycleGeneration,
                        "actor",
                        new(9, (ulong)priorCommand),
                        request.BoundSessionTail,
                        () => [5],
                        _ => SubmitResult.Ok,
                        token
                    )
                );
            }

            // The same peer sends this fence after the prior submission. Its notification
            // runs on the receive loop, so it can acknowledge ingress while routing is held.
            await owner.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey(
                    "actor",
                    node.RoutingId,
                    RoutingId.From("session"),
                    5
                ),
                _ => ValueTask.CompletedTask,
                token
            );
            var fence = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
                new("actor", 1, owner.RoutingId, owner.Status().LifecycleGeneration, 41, 51),
                new(
                    node.RoutingId,
                    node.Status().LifecycleGeneration,
                    "owner",
                    17,
                    RoutingId.From("session"),
                    5
                )
            );
            Assert.True(owner.TrySendBoundSessionReplacedNotification(node.RoutingId, fence));
            await received.Task.WaitAsync(token);
            node.ProcessReplyRelay(
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                new ZLinkServiceWireCodec.ReplyRelayRecord(
                    new(9, (ulong)priorCommand),
                    11,
                    new(4, 7),
                    2,
                    new("owner", 1, RoutingId.From("target"), 2, "store"),
                    1,
                    1,
                    (uint)RequestResult.Ok,
                    default
                ),
                default
            );
            Assert.Empty(order);
        }
        finally
        {
            release.Set();
            await blocker;
        }
        await close.WaitAsync(token);
        await relayed.Task.WaitAsync(token);
        Assert.Equal(new[] { priorCommand, 33 }, order.ToArray());

        ValueTask Record(int command)
        {
            order.Enqueue(command);
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task Cancelling_the_middle_submission_preserves_the_blocked_head()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "middle");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var middle = new CancellationTokenSource();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new List<string>();
        var binding = new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 1UL);
        var head = node.ScheduleBindingSubmissionAsync(
            binding,
            async token =>
            {
                await release.Task.WaitAsync(token);
                started.Add("A");
            },
            deadline.Token
        );
        Task Queue(string name, CancellationToken token) =>
            node.ScheduleBindingSubmissionAsync(
                binding,
                _ =>
                {
                    started.Add(name);
                    return ValueTask.CompletedTask;
                },
                token
            );

        var cancelled = Queue("B", middle.Token);
        Task? predecessor = null;
        // Read the exact task C will await on the exclusive submission scheduler.
        var inspect = node.ScheduleBindingSubmissionAsync(
            new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 2UL),
            _ =>
            {
                predecessor = node.BindingSubmissionTail(binding);
                return ValueTask.CompletedTask;
            },
            deadline.Token
        );
        var last = Queue("C", deadline.Token);
        try
        {
            await inspect.WaitAsync(deadline.Token);
            await node.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 2UL),
                _ => ValueTask.CompletedTask,
                deadline.Token
            );
            middle.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                cancelled.WaitAsync(deadline.Token)
            );
            Assert.True(cancelled.IsCanceled);
            Assert.False(Assert.IsAssignableFrom<Task>(predecessor).IsCompleted);
            Assert.False(last.IsCompleted);
            Assert.Empty(started);
        }
        finally
        {
            release.TrySetResult();
        }
        await Task.WhenAll(head, last).WaitAsync(deadline.Token);
        Assert.Equal(new[] { "A", "C" }, started);
    }

    [Fact]
    public async Task Cancelled_route_releases_the_next_submission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "cancel");
        using var lifetime = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocked = node.ScheduleBindingSubmissionAsync(
            new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 1UL),
            async token =>
            {
                entered.SetResult();
                await hold.Task.WaitAsync(token);
            },
            lifetime.Token
        );
        await entered.Task;
        var next = node.ScheduleBindingSubmissionAsync(
            new ZLinkManagedMeshNode.BoundSessionOrderKey("actor", default, default, 1UL),
            _ => ValueTask.CompletedTask,
            CancellationToken.None
        );
        lifetime.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => blocked);
        await next;
    }

    [Fact]
    public async Task Remote_unreliable_push_bypasses_blocked_reliable_submission_and_preserves_channel_order()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var session = new ZLinkManagedMeshNode(context, "mesh");
        await using var owner = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        var endpoint = $"inproc://session-unrel-{suffix}";
        var remote = $"inproc://owner-unrel-{suffix}";
        session.SetRoutingId(RoutingId.From("session"));
        owner.SetRoutingId(RoutingId.From("owner"));
        session.SetBind(endpoint);
        owner.SetBind(remote);
        owner.ConnectPeer(endpoint, session.RoutingId);
        session.ConnectPeer(remote, owner.RoutingId);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        var received = new ConcurrentQueue<(int Channel, byte Value)>();
        var latestByChannel = new ConcurrentDictionary<int, byte>();
        var unreliableReceived = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reliableReceived = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unreliableCount = 0;
        session.SetBoundSessionSendHandler(
            (_, record, frame) =>
            {
                int ch = record.HasChannel ? checked((int)record.Channel) : -1;
                byte value = frame[^1];
                received.Enqueue((ch, value));
                if (ch >= 0)
                {
                    latestByChannel[ch] = value;
                    if (Interlocked.Increment(ref unreliableCount) == 3)
                        unreliableReceived.TrySetResult();
                }
                else
                {
                    reliableReceived.TrySetResult();
                }
                return ValueTask.CompletedTask;
            }
        );
        session.Start();
        owner.Start();
        while (session.Status().AdmittedPeerCount != 1 || owner.Status().AdmittedPeerCount != 1)
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }

        var sessionRid = RoutingId.From("session-rid");
        var bindingKey = new ZLinkManagedMeshNode.BoundSessionOrderKey(
            "actor",
            session.RoutingId,
            sessionRid,
            5UL
        );
        var headEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blockedHead = owner.ScheduleBindingSubmissionAsync(
            bindingKey,
            async t =>
            {
                headEntered.TrySetResult();
                await releaseHead.Task.WaitAsync(t);
            },
            token
        );
        await headEntered.Task.WaitAsync(token);

        try
        {
            var reliableRecord = BoundSessionSendFixture.Record(
                "actor",
                1,
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                41,
                51,
                5
            );
            var unreliableRecord = BoundSessionSendFixture.Record(
                "actor",
                1,
                owner.RoutingId,
                owner.Status().LifecycleGeneration,
                41,
                51,
                5
            );
            unreliableRecord.Channel = 3;

            var reliableSend = owner
                .SendBoundSessionDirectAsync(
                    session.RoutingId,
                    reliableRecord,
                    [99],
                    token,
                    sessionRid
                )
                .AsTask();

            var firstUnreliable = owner
                .SendBoundSessionDirectAsync(
                    session.RoutingId,
                    unreliableRecord,
                    UnreliableStreamFrame(1),
                    token,
                    sessionRid
                )
                .AsTask();
            var secondUnreliable = owner
                .SendBoundSessionDirectAsync(
                    session.RoutingId,
                    unreliableRecord,
                    UnreliableStreamFrame(2),
                    token,
                    sessionRid
                )
                .AsTask();
            Assert.Equal(
                SubmitResult.Ok,
                owner.SendBoundSession(
                    session.RoutingId,
                    unreliableRecord,
                    UnreliableStreamFrame(3),
                    token,
                    sessionRid
                )
            );

            using var bypassTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(1));
            await Task.WhenAll(firstUnreliable, secondUnreliable, unreliableReceived.Task)
                .WaitAsync(bypassTimeout.Token);

            Assert.False(reliableSend.IsCompleted);
            Assert.Equal(new[] { (3, (byte)1), (3, (byte)2), (3, (byte)3) }, received.ToArray());
            Assert.Equal((byte)3, latestByChannel[3]);

            releaseHead.TrySetResult();
            await Task.WhenAll(blockedHead, reliableSend, reliableReceived.Task).WaitAsync(token);
            Assert.Equal(
                new[] { (3, (byte)1), (3, (byte)2), (3, (byte)3), (-1, (byte)99) },
                received.ToArray()
            );
        }
        finally
        {
            releaseHead.TrySetResult();
        }
    }

    [Fact]
    public async Task Remote_unreliable_push_reports_disconnect_failure_like_reliable()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var owner = new ZLinkManagedMeshNode(context, "mesh");
        owner.SetRoutingId(RoutingId.From("owner"));
        owner.SetBind($"inproc://owner-unrel-fail-{Guid.NewGuid():N}");
        owner.Start();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var token = deadline.Token;
        var missingPeer = RoutingId.From("missing-session");
        var record = BoundSessionSendFixture.Record(
            "actor",
            1,
            owner.RoutingId,
            owner.Status().LifecycleGeneration,
            41,
            51,
            5
        );
        record.Channel = 3;

        Assert.Equal(
            SubmitResult.NotConnected,
            owner.SendBoundSession(missingPeer, record, [1], token, RoutingId.From("s"))
        );
        var error = await Assert.ThrowsAsync<ZlinkSubmitException>(async () =>
            await owner.SendBoundSessionDirectAsync(
                missingPeer,
                record,
                [1],
                token,
                RoutingId.From("s")
            )
        );
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, error.Result);
    }

    private static byte[] UnreliableStreamFrame(byte value)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "SessionPush",
            ZlinkStreamMetadata.Empty
        );
        var encodedHeader = new ZlinkStreamHeaderCodec().Encode(header);
        return ZLinkStreamFrameCodec.Encode(encodedHeader.Span, [value]);
    }

    private sealed class OrderedReplyRelayTarget(Action onRelay) : IRelocationReplyRelayTarget
    {
        public ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord?> RelayAsync(
            ZLinkServiceWireCodec.ReplyRelayRecord relay,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            IReadOnlyList<Message> payload,
            CancellationToken cancellationToken
        )
        {
            onRelay();
            return ValueTask.FromResult<ZLinkServiceWireCodec.ReplyRelayAckRecord?>(null);
        }
    }
}
