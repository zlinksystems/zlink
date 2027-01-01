using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Streams;
using static Zlink.Framework.UnitTests.BoundSessionReplacementLifecycleTests;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class SessionActorCoordinatorTests
{
    private sealed class BindingOrderFixture
    {
        private readonly ZLinkServiceWireCodec.RequestSourceFence _owner;
        internal readonly ZLinkFrameworkRuntime Runtime;
        internal readonly TestStream Stream = new(RoutingId.From("ordered-binding"));
        internal readonly ActorRef Actor = new("ordered", 1, "actors", RoutingId.From("node"));
        internal readonly TaskCompletionSource Confirm = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal readonly CancellationTokenSource Cancellation = new();
        internal readonly ZLinkSessionContext Context;
        internal readonly Task<IZLinkSessionActor> Binding;
        internal readonly TaskCompletionSource<ZLinkSessionActorBindingTable.PendingBinding> Ready =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ZLinkSessionActorBindingTable Table =>
            Runtime._actorBoundSessionCoordinator._sessionBindings;
        internal int Closes;
        internal string Token = "";
        internal bool ChangeGeneration;

        internal BindingOrderFixture(
            UnreliableRecordingStreamSocket? socket = null,
            ZLinkSessionContext? session = null,
            ZLinkServiceWireCodec.RequestSourceFence? owner = null
        )
        {
            _owner = owner ?? FixtureOwner;
            Runtime = session?.Runtime ?? CreateRuntime();
            ZLinkManagedStream? managed = null;
            if (socket is not null)
            {
                managed = new ZLinkManagedStream(
                    socket,
                    Stream.RoutingId!.Value,
                    new ZLinkCodecRegistryBuilder()
                );
                managed.UpdateAddresses("tcp://127.0.0.1:41001", "tcp://127.0.0.1:41002");
            }
            Context =
                session
                ?? new ZLinkSessionContext(
                    Runtime,
                    (IZLinkStream?)managed ?? Stream,
                    new TestSessionHandlerRegistry(),
                    () =>
                    {
                        Assert.Equal(2, Stream.Writes.Count);
                        Closes++;
                        return ValueTask.CompletedTask;
                    },
                    static _ => ValueTask.CompletedTask
                );
            Binding = Context
                .ActorCoordinator.BindOrGetActorAsync(
                    Context,
                    Actor,
                    async (context, actor, attempt, _, token) =>
                    {
                        var identity = await ConfirmWithOwnerAsync(
                            context,
                            actor,
                            attempt,
                            _owner,
                            token
                        );
                        Token = identity.BindingToken;
                        Ready.SetResult(attempt);
                        await Confirm.Task;
                        return ChangeGeneration
                            ? identity with
                            {
                                BindingGeneration = identity.BindingGeneration + 1,
                            }
                            : identity;
                    },
                    Cancellation.Token
                )
                .AsTask();
        }

        internal ValueTask<ZLinkSessionOutboundAdmission> Push(
            ZLinkSessionPushIdentity key,
            byte value,
            byte? channel = null
        ) => Table.AdmitBoundSessionPushAsync(key, ActorFrame([value]), channel);

        internal Task Close(ZLinkSessionPushIdentity key) =>
            Table
                .CloseCurrentAsync(
                    _owner,
                    new Pb.BoundSessionClose
                    {
                        Correlation = 1,
                        ActorId = key.ActorId,
                        ActorObjectGeneration = key.ObjectGeneration,
                        Session = new()
                        {
                            SessionOwnerNodeRid = ByteString.CopyFrom(_owner.NodeRid.ToBytes()),
                            SessionOwnerNodeGeneration = _owner.NodeGeneration,
                            SessionOwnerId = _owner.OwnerId,
                            SessionOwnerLeaseGeneration = _owner.LeaseGeneration,
                            SessionRid = ByteString.CopyFrom(Context.RoutingId!.Value.ToBytes()),
                            RetiredBindingGeneration = key.ExpectedBindingGeneration,
                        },
                    },
                    CancellationToken.None
                )
                .AsTask();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pending_bind_holds_42_in_order_and_matching_abort_withdraws_it(bool abort)
    {
        var fixture = new BindingOrderFixture();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var token = deadline.Token;
        var pending = await fixture.Ready.Task.WaitAsync(token);
        var key = pending.Key;
        var original = BindingAbsentSeal(key.ActorId, fixture.Context);
        var seal = original with
        {
            Actor = original.Actor with { Actor = new(key.ActorId, key.ObjectGeneration) },
            Session = new(
                FixtureOwner.NodeRid,
                FixtureOwner.NodeGeneration,
                FixtureOwner.OwnerId,
                FixtureOwner.LeaseGeneration,
                fixture.Context.RoutingId!.Value,
                key.ExpectedBindingGeneration
            ),
        };
        var table = fixture.Table;
        await fixture.Push(key, 1);
        var waiting = table.SealCanonicalRouteAsync(seal, token).AsTask();
        await fixture.Push(key, 2);
        await table._lane.RunAsync(static () => { });
        var rollback = BindingAbsentAbort(seal);
        try
        {
            Assert.Equal(3, pending.Count);
            Assert.False(waiting.IsCompleted);
            Assert.False(
                await table.RouteCanonicalAsync(rollback with { RelocationId = new(7, 8) }, default)
            );
            Assert.False(waiting.IsCompleted);
            if (abort)
            {
                Assert.True(await table.RouteCanonicalAsync(rollback, default));
                Assert.Null(await waiting.WaitAsync(token));
                Assert.Equal(2, pending.Count);
            }
            Assert.Empty(fixture.Stream.Writes);
        }
        finally
        {
            fixture.Confirm.TrySetResult();
        }
        await fixture.Binding.WaitAsync(token);
        if (!abort)
        {
            var terminal = await waiting.WaitAsync(token);
            Assert.Equal(Pb.SessionSealResult.Sealed, terminal!.Value.SealResult);
            Assert.True(await table.RouteCanonicalAsync(rollback, default));
        }
        Assert.True((await table.AcceptAsync(key.ActorId, fixture.Token)).Accepted);
        await table.CompleteAcceptedAsync(key.ActorId, fixture.Token);
        await fixture.Push(key, 3);
        Assert.Equal(
            new byte[] { 1, 2, 3 },
            fixture.Stream.Writes.Select(write => write.Payload.Single()).ToArray()
        );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SessionActorBinding_DeliversInOrder(bool close)
    {
        var fixture = new BindingOrderFixture();
        var attempt = await fixture.Ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.Push(attempt.Key, 1);
        await fixture.Push(attempt.Key, 2);
        var terminal = close ? fixture.Close(attempt.Key) : Task.CompletedTask;
        await fixture.Table._lane.RunAsync(static () => { });
        Assert.Empty(fixture.Stream.Headers);
        Assert.Equal(close ? 3 : 2, attempt.Count);
        if (close)
            Assert.False(terminal.IsCompleted);
        var repeated = fixture.Context.ActorCoordinator.BindOrGetActorAsync(
            fixture.Context,
            fixture.Actor,
            ConfirmWithDescriptorFixture,
            CancellationToken.None
        );
        Assert.False(repeated.IsCompleted);
        fixture.Confirm.SetResult();
        var bound = await fixture.Binding.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Same(bound, await repeated.AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
        if (!close)
            await fixture.Push(attempt.Key, 3);
        await terminal.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("$zlink.actor.bound", fixture.Stream.Headers[0].Name);
        Assert.Equal(2, fixture.Stream.ControlWrites.Count);
        Assert.Equal(
            close ? new byte[] { 1, 2 } : new byte[] { 1, 2, 3 },
            fixture.Stream.Writes.Select(write => write.Payload.Single()).ToArray()
        );
        Assert.Equal(close ? 1 : 0, fixture.Closes);
        Assert.Equal(0, attempt.Count);
    }

    [Fact]
    public async Task SessionActorBinding_RoutesByGeneration()
    {
        var fixture = new BindingOrderFixture();
        var attempt = await fixture.Ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
        fixture.Confirm.SetResult();
        await fixture.Binding;
        var replacement = new TestStream(RoutingId.From("replacement"));
        var next = CreateSessionContext(fixture.Runtime, replacement);
        var ready = new TaskCompletionSource<ZLinkSessionPushIdentity>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var confirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var binding = next.ActorCoordinator.BindOrGetActorAsync(
            next,
            fixture.Actor,
            async (context, actor, pending, started, token) =>
            {
                var identity = await ConfirmWithDescriptorFixture(
                    context,
                    actor,
                    pending,
                    started,
                    token
                );
                ready.SetResult(pending.Key);
                await confirm.Task;
                return identity;
            },
            CancellationToken.None
        );
        var key = await ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.Push(key, 2);
        await fixture.Push(attempt.Key, 1);
        Assert.Equal((byte)1, Assert.Single(fixture.Stream.Writes).Payload.Single());
        confirm.SetResult();
        await binding;
        await fixture.Push(key, 3);
        Assert.Single(fixture.Stream.Writes);
        Assert.Equal(
            new byte[] { 2, 3 },
            replacement.Writes.Select(write => write.Payload.Single()).ToArray()
        );
    }

    [Fact]
    public async Task SessionActorBinding_SubmitsChannelsInOrder()
    {
        var socket = new UnreliableRecordingStreamSocket();
        var fixture = new BindingOrderFixture(socket);
        var attempt = await fixture.Ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.Push(attempt.Key, 1, 1);
        await fixture.Push(attempt.Key, 2, 2);
        await fixture.Push(attempt.Key, 3, 1);
        Assert.Equal(3, attempt.Count);
        fixture.Confirm.SetResult();
        await fixture.Binding;
        await fixture.Push(attempt.Key, 4);
        Assert.Equal(
            new byte[] { 1, 2, 3, 4 },
            socket.Submissions.Select(write => write.Body.Single()).ToArray()
        );
        Assert.Equal(0, attempt.Count);
    }

    private static int CountDrops(ConcurrentQueue<Activity> activities, RoutingId session)
    {
        MessageFlowDeliveryTests.WaitForDelivery();
        return activities.Count(activity =>
            Equals(activity.GetTagItem("event_id"), "zlink.dispatch_error")
            && Equals(activity.GetTagItem("action"), "drop")
            && Equals(activity.GetTagItem("stream_session_id"), session.ToHex())
        );
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, true)]
    public async Task SessionActorBinding_HandlesReplacementBeforePublication(
        bool deadline,
        bool publishNextFirst,
        bool retryOnRetiredSession
    )
    {
        var node = RoutingId.From($"owner-{Guid.NewGuid():N}");
        await using var retired = await HostedReplacementFixture.CreateAsync(
            node,
            "tcp://127.0.0.1:0",
            deadline
                ? ReplacementCallbackBehavior.WaitForDeadline
                : ReplacementCallbackBehavior.Success,
            callbackTimeout: TimeSpan.FromMilliseconds(500)
        );
        var rid = retired.SessionRid;
        var context = retired.Lifetime.Context;
        using var listener = CaptureStreamActivities(out var activities);
        var owner = new ZLinkServiceWireCodec.RequestSourceFence(
            retired.SessionOwnerId,
            retired.SessionOwnerLeaseGeneration,
            node,
            retired.SessionOwnerNodeGeneration
        );
        var fixture = new BindingOrderFixture(session: context, owner: owner);
        var timeout = TimeSpan.FromSeconds(5);
        var attempt = await fixture.Ready.Task.WaitAsync(timeout);
        var key = attempt.Key;
        var first = RoutingId.From("push-one");
        var second = RoutingId.From("push-two");
        await fixture.Table.AdmitBoundSessionPushAsync(key, ActorFrame([1]), null, first);
        await fixture.Table.AdmitBoundSessionPushAsync(key, ActorFrame([2]), null, second);
        var close = fixture.Close(key);
        await fixture.Table._lane.RunAsync(static () => { });
        Assert.Equal(3, attempt.Count);
        var source = RoutingId.From("actor-owner");
        var record = new ZLinkServiceWireCodec.BoundSessionReplacedRecord(
            new(key.ActorId, key.ObjectGeneration, source, 1, 1, 1),
            new(
                node,
                owner.NodeGeneration,
                owner.OwnerId,
                owner.LeaseGeneration,
                rid,
                key.ExpectedBindingGeneration
            )
        );
        var stale = record with
        {
            RetiredSession = record.RetiredSession with
            {
                SessionOwnerLeaseGeneration = owner.LeaseGeneration + 1,
            },
        };
        Assert.False(
            fixture.Runtime.TryHandleBoundSessionReplacedNotification("actors", node, source, stale)
        );
        Assert.Equal(3, attempt.Count);
        Assert.Equal(0, retired.Lifetime.CallbackCount);
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Contains(
            activities,
            item =>
                Equals(item.GetTagItem("packet_name"), "boundSessionReplaced")
                && Equals(item.GetTagItem("source_rid"), source.ToHex())
                && Equals(item.GetTagItem("reason"), "stale_target")
        );
        await using var next = await ReplacementFixture.CreateAsync(
            ReplacementCallbackBehavior.Success,
            sharedRuntime: fixture.Runtime,
            sessionRid: RoutingId.From("next-session")
        );
        if (publishNextFirst)
        {
            var successor = new BindingOrderFixture(session: next.Lifetime.Context, owner: owner);
            var newer = await successor.Ready.Task.WaitAsync(timeout);
            Assert.True(newer.Key.ExpectedBindingGeneration > key.ExpectedBindingGeneration);
            successor.Confirm.SetResult();
            await successor.Binding.WaitAsync(timeout);
            Assert.Equal(0, attempt.Count);
            Assert.Equal(0, retired.Lifetime.CallbackCount);
            Assert.False(
                fixture.Runtime.TryHandleBoundSessionReplacedNotification(
                    "actors",
                    node,
                    source,
                    stale
                )
            );
        }
        Assert.True(
            fixture.Runtime.TryHandleBoundSessionReplacedNotification(
                "actors",
                node,
                source,
                record
            )
        );
        Assert.Equal(0, attempt.Count);
        fixture.Confirm.SetResult();
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => close.WaitAsync(timeout));
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => fixture.Binding.WaitAsync(timeout));
        await retired.Lifetime.CallbackStarted.Task.WaitAsync(timeout);
        Assert.False(fixture.Runtime.TryGetSessionActorBinding(key.ActorId, context, out _));
        Assert.Equal(1, retired.Lifetime.CallbackCount);

        if (!publishNextFirst)
            next.BindRetiredSessionActor(key.ActorId);
        BindingOrderFixture? pending = null;
        if (!deadline)
        {
            await retired.Socket.FrameSent.Task.WaitAsync(timeout);
            await retired.Time.TimerScheduled.Task.WaitAsync(timeout);
            Assert.Equal(1, retired.Socket.SendCount);
            retired.Time.Advance(TimeSpan.FromMilliseconds(99));
            Assert.Equal(0, retired.Socket.DisconnectCount);
            if (retryOnRetiredSession)
            {
                pending = new BindingOrderFixture(session: context, owner: owner);
                await pending.Ready.Task.WaitAsync(timeout);
                Assert.False(pending.Binding.IsCompleted);
            }
            retired.Time.Advance(TimeSpan.FromMilliseconds(1));
        }
        await retired.Socket.DisconnectStarted.Task.WaitAsync(timeout);
        if (pending is not null)
        {
            pending.Confirm.SetException(new InvalidOperationException());
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                pending.Binding.WaitAsync(timeout)
            );
        }
        Assert.Equal(1, retired.Socket.DisconnectCount);
        Assert.Equal(0, retired.Time.ActiveTimerCount);
        Assert.Equal(deadline ? 0 : 1, retired.Socket.SendCount);
        Assert.Equal(0, next.Socket.DisconnectCount);
        Assert.True(
            fixture.Runtime.TryGetSessionActorBinding(key.ActorId, next.Lifetime.Context, out _)
        );
        Assert.Equal(2, CountDrops(activities, rid));
        foreach (var sender in new[] { first, second })
        {
            Assert.Single(
                activities,
                item =>
                    Equals(item.GetTagItem("event_id"), "zlink.dispatch_error")
                    && Equals(item.GetTagItem("action"), "drop")
                    && Equals(item.GetTagItem("stream_session_id"), rid.ToHex())
                    && Equals(item.GetTagItem("source_rid"), sender.ToHex())
            );
        }
    }

    [Theory]
    [InlineData("rejected")]
    [InlineData("timeout")]
    [InlineData("cancelled")]
    [InlineData("closed")]
    [InlineData("replaced")]
    [InlineData("shutdown")]
    [InlineData("unbind")]
    [InlineData("generation")]
    public async Task SessionActorBinding_CompletesWithFailure(string outcome)
    {
        var fixture = new BindingOrderFixture();
        using var listener = BoundSessionReplacementLifecycleTests.CaptureStreamActivities(
            out var activities
        );
        var attempt = await fixture.Ready.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.Push(attempt.Key, 1);
        await fixture.Push(attempt.Key, 2);
        var close = fixture.Close(attempt.Key);
        await fixture.Table._lane.RunAsync(static () => { });
        Assert.Equal(3, attempt.Count);
        Assert.False(close.IsCompleted);
        switch (outcome)
        {
            case "rejected":
                fixture.Confirm.SetException(new InvalidOperationException());
                break;
            case "timeout":
                fixture.Confirm.SetException(new TimeoutException());
                break;
            case "cancelled":
                fixture.Cancellation.Cancel();
                break;
            case "closed":
                fixture.Table.StopSessionEgress(fixture.Context);
                break;
            case "replaced":
                await BindWithDescriptorFixtureAsync(
                    CreateSessionContext(fixture.Runtime, "winner"),
                    fixture.Actor,
                    CancellationToken.None
                );
                break;
            case "unbind":
                await fixture.Table.UnbindAsync(
                    fixture.Actor.ActorId,
                    fixture.Context,
                    fixture.Token
                );
                break;
            case "generation":
                fixture.ChangeGeneration = true;
                fixture.Confirm.SetResult();
                break;
            case "shutdown":
                await fixture.Table.FailPendingEgressAsync();
                break;
        }
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            close.WaitAsync(TimeSpan.FromSeconds(5))
        );
        fixture.Confirm.TrySetResult();
        switch (outcome)
        {
            case "rejected":
                await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.Binding);
                break;
            case "timeout":
                await Assert.ThrowsAsync<TimeoutException>(() => fixture.Binding);
                break;
            case "cancelled":
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.Binding);
                break;
            default:
                await Assert.ThrowsAsync<ZLinkFrameworkException>(() => fixture.Binding);
                break;
        }
        Assert.Equal(0, attempt.Count);
        Assert.Equal(2, CountDrops(activities, fixture.Context.RoutingId!.Value));
        Assert.Empty(fixture.Stream.Headers);
        Assert.Equal(0, fixture.Closes);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(0, true)]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task Close_waits_for_prior_Core_admission_in_the_binding_lane(
        int kind,
        bool cancelClose
    )
    {
        for (var iteration = 0; iteration < 40; iteration++)
        {
            var events = new System.Collections.Concurrent.ConcurrentQueue<string>();
            var runtime = CreateRuntime();
            var socket = new AdmissionStreamSocket(events);
            var stream = new ZLinkManagedStream(
                socket,
                RoutingId.From("ordered-session"),
                runtime.Registration.Codecs
            );
            var context = new ZLinkSessionContext(
                runtime,
                stream,
                new TestSessionHandlerRegistry(),
                () =>
                {
                    events.Enqueue("close");
                    return ValueTask.CompletedTask;
                },
                static _ => ValueTask.CompletedTask
            );
            var table = new ZLinkSessionActorBindingTable(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(1)
            );
            var route = SessionBindingRoute("ordered-actor", 1);
            var owner = RoutingId.From("ordered-owner");
            var actor = new ZLinkSessionActor(
                context,
                route.Ref.ActorId,
                stream.RoutingId!.Value,
                "ordered-binding"
            );
            await table.BindAsync(
                ZLinkActorId.FromBoundary(route.Ref.ActorId, "actor"),
                context,
                actor.BindingToken,
                actor,
                5,
                route,
                7,
                owner,
                "owner",
                11
            );
            var header = new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Response,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq | ZlinkStreamHeaderFlags.HasActorSlot,
                new ZlinkStreamRequestSeq(1),
                "",
                ZlinkStreamMetadata.Empty,
                ActorSlot: actor.Slot
            );
            var frame = ActorFrame([1, 2, 3]);
            var entry = (await table.GetBindingAsync(route.Ref.ActorId, actor.BindingToken))!;
            var send = kind switch
            {
                0 => table.SubmitStreamReplyAsync(
                    context,
                    header,
                    _ => socket.SendAsync(stream.RoutingId.Value, Message.From(frame))
                ),
                1 => table
                    .AdmitOutboundAsync(
                        new(
                            route.Ref.ActorId,
                            route.Ref.ObjectGeneration,
                            5,
                            7,
                            stream.RoutingId.Value
                        ),
                        frame
                    )
                    .AsTask(),
                _ => table.DeliverReplyAsync(route.Ref.ActorId, entry, frame).AsTask(),
            };
            await socket.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var request = new Pb.BoundSessionClose
            {
                Correlation = 1,
                ActorId = route.Ref.ActorId,
                ActorObjectGeneration = route.Ref.ObjectGeneration,
                Session = new()
                {
                    SessionOwnerNodeRid = ByteString.CopyFrom(owner.ToBytes()),
                    SessionOwnerNodeGeneration = 7,
                    SessionOwnerId = "owner",
                    SessionOwnerLeaseGeneration = 11,
                    SessionRid = ByteString.CopyFrom(stream.RoutingId.Value.ToBytes()),
                    RetiredBindingGeneration = 5,
                },
            };
            using var cancellation = new CancellationTokenSource();
            var close = table
                .CloseCurrentAsync(
                    new ZLinkServiceWireCodec.RequestSourceFence("owner", 11, owner, 7),
                    request,
                    cancellation.Token
                )
                .AsTask();
            if (cancelClose)
                cancellation.Cancel();
            socket.Release.TrySetResult();
            await send.WaitAsync(TimeSpan.FromSeconds(5));
            if (cancelClose)
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => close);
                Assert.Equal(new[] { "admitted" }, events);
            }
            else
            {
                await close.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(new[] { "admitted", "close" }, events);
            }
        }
    }

    [Fact]
    public async Task Pending_submission_does_not_block_another_binding_bind_or_close()
    {
        var failures = new List<string>();
        for (var iteration = 0; iteration < 40; iteration++)
        {
            var runtime = CreateRuntime();
            var owner = RoutingId.From("ordered-owner");
            var events = new System.Collections.Concurrent.ConcurrentQueue<string>();
            var socket = new AdmissionStreamSocket(events);
            var stream = new ZLinkManagedStream(
                socket,
                RoutingId.From("blocked-session"),
                runtime.Registration.Codecs
            );
            var contextA = new ZLinkSessionContext(
                runtime,
                stream,
                new TestSessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var contextB = CreateSessionContext(runtime, "independent-session-b");
            var contextC = CreateSessionContext(runtime, "independent-session-c");
            var table = new ZLinkSessionActorBindingTable(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(1)
            );
            var routeA = SessionBindingRoute("blocked-actor-a", 1);
            var routeB = SessionBindingRoute("independent-actor-b", 1);
            var routeC = SessionBindingRoute("independent-actor-c", 1);

            async Task<ZLinkSessionActor> BindAsync(
                ZLinkSessionBindingRoute route,
                ZLinkSessionContext context,
                string token
            )
            {
                var actor = new ZLinkSessionActor(
                    context,
                    route.Ref.ActorId,
                    context.RoutingId!.Value,
                    token
                );
                await table.BindAsync(
                    ZLinkActorId.FromBoundary(route.Ref.ActorId, "actor"),
                    context,
                    token,
                    actor,
                    5,
                    route,
                    7,
                    owner,
                    "owner",
                    11
                );
                return actor;
            }

            await BindAsync(routeA, contextA, "binding-a");
            await BindAsync(routeB, contextB, "binding-b");
            var pending = table
                .AdmitOutboundAsync(
                    new(
                        routeA.Ref.ActorId,
                        routeA.Ref.ObjectGeneration,
                        5,
                        7,
                        stream.RoutingId!.Value
                    ),
                    ActorFrame([1, 2, 3])
                )
                .AsTask();
            await socket.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var bindC = BindAsync(routeC, contextC, "binding-c");
            var closeB = table
                .CloseCurrentAsync(
                    new ZLinkServiceWireCodec.RequestSourceFence("owner", 11, owner, 7),
                    new Pb.BoundSessionClose
                    {
                        Correlation = 1,
                        ActorId = routeB.Ref.ActorId,
                        ActorObjectGeneration = routeB.Ref.ObjectGeneration,
                        Session = new()
                        {
                            SessionOwnerNodeRid = ByteString.CopyFrom(owner.ToBytes()),
                            SessionOwnerNodeGeneration = 7,
                            SessionOwnerId = "owner",
                            SessionOwnerLeaseGeneration = 11,
                            SessionRid = ByteString.CopyFrom(contextB.RoutingId!.Value.ToBytes()),
                            RetiredBindingGeneration = 5,
                        },
                    },
                    CancellationToken.None
                )
                .AsTask();
            try
            {
                await Task.WhenAll(bindC, closeB).WaitAsync(TimeSpan.FromMilliseconds(500));
            }
            catch (TimeoutException)
            {
                failures.Add($"iteration={iteration}: another binding did not bind and close");
            }
            catch (Exception error)
            {
                failures.Add($"iteration={iteration}: {error.GetType().Name}: {error.Message}");
            }
            finally
            {
                socket.Release.TrySetResult();
                await pending.WaitAsync(TimeSpan.FromSeconds(5));
                await Task.WhenAll(bindC, closeB).WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        Assert.Empty(failures);
    }

    [Fact]
    public async Task Expired_close_deadline_releases_host_state_lane_and_skips_close()
    {
        var failures = new List<string>();
        for (var iteration = 0; iteration < TestRepeat.Count(40); iteration++)
        {
            var runtime = CreateRuntime();
            var owner = RoutingId.From("ordered-owner");
            var events = new System.Collections.Concurrent.ConcurrentQueue<string>();
            var socket = new AdmissionStreamSocket(events);
            var stream = new ZLinkManagedStream(
                socket,
                RoutingId.From("deadline-session"),
                runtime.Registration.Codecs
            );
            var closeCount = 0;
            var contextA = new ZLinkSessionContext(
                runtime,
                stream,
                new TestSessionHandlerRegistry(),
                () =>
                {
                    Interlocked.Increment(ref closeCount);
                    return ValueTask.CompletedTask;
                },
                static _ => ValueTask.CompletedTask
            );
            var contextB = CreateSessionContext(runtime, "deadline-independent-session");
            var table = new ZLinkSessionActorBindingTable(
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(1)
            );
            var routeA = SessionBindingRoute("deadline-actor-a", 1);
            var routeB = SessionBindingRoute("deadline-actor-b", 1);
            var actorA = new ZLinkSessionActor(
                contextA,
                routeA.Ref.ActorId,
                stream.RoutingId!.Value,
                "deadline-binding-a"
            );
            var actorB = new ZLinkSessionActor(
                contextB,
                routeB.Ref.ActorId,
                contextB.RoutingId!.Value,
                "deadline-binding-b"
            );

            async Task BindAsync(
                ZLinkSessionBindingRoute route,
                ZLinkSessionActor actor,
                ZLinkSessionContext context
            ) =>
                await table.BindAsync(
                    ZLinkActorId.FromBoundary(route.Ref.ActorId, "actor"),
                    context,
                    actor.BindingToken,
                    actor,
                    5,
                    route,
                    7,
                    owner,
                    "owner",
                    11
                );

            await BindAsync(routeA, actorA, contextA);
            var pending = table
                .AdmitOutboundAsync(
                    new(
                        routeA.Ref.ActorId,
                        routeA.Ref.ObjectGeneration,
                        5,
                        7,
                        stream.RoutingId!.Value
                    ),
                    ActorFrame([4, 5, 6])
                )
                .AsTask();
            await socket.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var deadline = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            var expiredClose = table
                .CloseCurrentAsync(
                    new ZLinkServiceWireCodec.RequestSourceFence("owner", 11, owner, 7),
                    new Pb.BoundSessionClose
                    {
                        Correlation = 2,
                        ActorId = routeA.Ref.ActorId,
                        ActorObjectGeneration = routeA.Ref.ObjectGeneration,
                        Session = new()
                        {
                            SessionOwnerNodeRid = ByteString.CopyFrom(owner.ToBytes()),
                            SessionOwnerNodeGeneration = 7,
                            SessionOwnerId = "owner",
                            SessionOwnerLeaseGeneration = 11,
                            SessionRid = ByteString.CopyFrom(stream.RoutingId.Value.ToBytes()),
                            RetiredBindingGeneration = 5,
                        },
                    },
                    deadline.Token
                )
                .AsTask();
            try
            {
                await expiredClose.WaitAsync(TimeSpan.FromMilliseconds(500));
                failures.Add($"iteration={iteration}: close completed before its deadline");
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested) { }
            catch (TimeoutException)
            {
                failures.Add($"iteration={iteration}: close remained blocked past its deadline");
            }
            catch (Exception error)
            {
                failures.Add($"iteration={iteration}: {error.GetType().Name}: {error.Message}");
            }

            var bindB = BindAsync(routeB, actorB, contextB);
            var closeB = table
                .CloseCurrentAsync(
                    new ZLinkServiceWireCodec.RequestSourceFence("owner", 11, owner, 7),
                    new Pb.BoundSessionClose
                    {
                        Correlation = 3,
                        ActorId = routeB.Ref.ActorId,
                        ActorObjectGeneration = routeB.Ref.ObjectGeneration,
                        Session = new()
                        {
                            SessionOwnerNodeRid = ByteString.CopyFrom(owner.ToBytes()),
                            SessionOwnerNodeGeneration = 7,
                            SessionOwnerId = "owner",
                            SessionOwnerLeaseGeneration = 11,
                            SessionRid = ByteString.CopyFrom(contextB.RoutingId!.Value.ToBytes()),
                            RetiredBindingGeneration = 5,
                        },
                    },
                    CancellationToken.None
                )
                .AsTask();
            try
            {
                await Task.WhenAll(bindB, closeB).WaitAsync(TimeSpan.FromMilliseconds(500));
            }
            catch (TimeoutException)
            {
                failures.Add(
                    $"iteration={iteration}: binding lane did not progress after deadline"
                );
            }
            catch (Exception error)
            {
                failures.Add($"iteration={iteration}: {error.GetType().Name}: {error.Message}");
            }
            finally
            {
                socket.Release.TrySetResult();
                await pending.WaitAsync(TimeSpan.FromSeconds(5));
                await Task.WhenAll(bindB, closeB).WaitAsync(TimeSpan.FromSeconds(5));
                if (!expiredClose.IsCompleted)
                {
                    try
                    {
                        await expiredClose.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    catch (OperationCanceledException) when (deadline.IsCancellationRequested) { }
                }
                var afterDeadline = await table
                    .AdmitOutboundAsync(
                        new(
                            routeA.Ref.ActorId,
                            routeA.Ref.ObjectGeneration,
                            5,
                            7,
                            stream.RoutingId.Value
                        ),
                        ActorFrame([7, 8, 9])
                    )
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ZLinkSessionOutboundDelivery.Delivered, afterDeadline.Delivery);
            }

            Assert.Equal(0, Volatile.Read(ref closeCount));
        }

        Assert.Empty(failures);
    }

    private sealed class AdmissionStreamSocket(
        System.Collections.Concurrent.ConcurrentQueue<string> events
    ) : IZLinkBackendStreamSocket
    {
        internal TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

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

        public async Task SendAsync(
            RoutingId routingId,
            Message payload,
            CancellationToken cancellationToken = default
        )
        {
            using (payload)
            {
                Started.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken);
                events.Enqueue("admitted");
            }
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
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
