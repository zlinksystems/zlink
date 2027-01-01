using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using ZLinkSessionBindingIdentity = Zlink.Framework.Runtime.Streams.ZLinkSessionBindingIdentity;

namespace Zlink.Framework.UnitTests;

public sealed partial class SessionActorCoordinatorTests
{
    [Fact]
    public void StreamDispatchMetadataExcludesReservedKeys()
    {
        var context = CreateSessionContext(CreateRuntime(), "metadata-session");
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasMetadata,
            null,
            "Metadata",
            ZlinkStreamMetadata
                .Empty.With("__zlink.a", "internal")
                .With("$zlink.b", "control")
                .With("zlink.x", "application")
                .With("__zlinkx", "application")
        );

        var dispatch = Assert.IsType<ZLinkSessionDispatchContext>(context.EnterDispatch(header));
        Assert.Null(dispatch.Metadata.Find("__zlink.a"));
        Assert.Null(dispatch.Metadata.Find("$zlink.b"));
        Assert.Equal("application", dispatch.Metadata.Find("zlink.x"));
        Assert.Equal("application", dispatch.Metadata.Find("__zlinkx"));
        Assert.Equal("internal", header.Metadata.Get("__zlink.a"));
        context.ExitDispatch();
    }

    [Fact]
    public void StreamRelayPolicyExcludesReservedKeysEvenWhenAllowed()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.MetadataPolicy.SessionToActorKeys.UnionWith([
            "__zlink.a",
            "$zlink.b",
            "zlink.x",
            "__zlinkx",
        ]);
        var policy = new ZLinkMessageMetadataPolicy(registration);

        Assert.False(policy.CanForward("__zlink.a"));
        Assert.False(policy.CanForward("$zlink.b"));
        Assert.True(policy.CanForward("zlink.x"));
        Assert.True(policy.CanForward("__zlinkx"));
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 2)]
    [InlineData(false, 3)]
    [InlineData(true, 3)]
    public async Task Terminal_reply_after_binding_end_preserves_sequence(bool ended, int mode)
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("late-reply"));
        var context = CreateSessionContext(runtime, stream);
        var actor = new ActorRef("late-reply-actor", 1, "actors", RoutingId.From("actor-node"));
        var bound = Assert.IsType<ZLinkSessionActor>(
            await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
        );
        var request = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(17),
            "LateReply",
            ZlinkStreamMetadata.Empty,
            CorrelationId: "late-reply-correlation",
            ActorSlot: bound.Slot
        );
        Assert.NotNull(context.EnterDispatch(request));
        var reply = context.Client.Reply(new SessionPush("done"));
        var actorReply =
            mode == 2
                ? ZLinkActorReply.FromError(new InvalidOperationException("ended"))
                : new ZLinkActorReply(
                    ZlinkStreamMessageKind.Response,
                    ZlinkStreamCodec.Json,
                    "{}"u8.ToArray(),
                    ZlinkStreamHeaderFlags.None,
                    ZlinkStreamMetadata.Empty
                );
        if (ended)
            runtime.UnbindSessionActor(actor.ActorId, context, bound.BindingToken);
        if (mode == 0)
            await reply.Async();
        else if (mode == 3)
            await context.ReplyErrorAsync(
                request,
                new InvalidOperationException("ended"),
                CancellationToken.None
            );
        else
            await context.ReplyActorRawAsync(request, actorReply, CancellationToken.None);
        Assert.Equal(
            ended
                ? ["$zlink.actor.bound", "$zlink.actor.generation", "$zlink.actor.unbound", ""]
                : new[] { "$zlink.actor.bound", "$zlink.actor.generation", "" },
            stream.Headers.Select(header => header.Name)
        );
        var terminal = stream.Headers.Last();
        Assert.Equal(
            mode >= 2 ? ZlinkStreamMessageKind.Error : ZlinkStreamMessageKind.Response,
            terminal.Kind
        );
        Assert.Equal(ended ? (ushort?)null : bound.Slot, terminal.ActorSlot);
        Assert.Equal(new ZlinkStreamRequestSeq(17), terminal.RequestSeq);
        Assert.Equal("late-reply-correlation", terminal.CorrelationId);
        context.ExitDispatch();
    }

    [Fact]
    public async Task Bind_without_a_Session_owner_descriptor_is_rejected_as_Unavailable()
    {
        // Session-Actor binding §4: the Session owner identity comes from its MeshNode
        // descriptor. A runtime that has not started has no descriptor, so bind is rejected
        // with Unavailable and leaves no binding instead of using a made-up identity.
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "no-descriptor");
        var actor = new ActorRef("actor-no-descriptor", 1, "actors", RoutingId.From("actor-node"));

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await context.ActorCoordinator.BindOrGetActorAsync(
                context,
                actor,
                CancellationToken.None
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.False(runtime.TryGetSessionActorBinding(actor.ActorId, context, out _));
    }

    [Fact]
    public async Task Closed_binding_seal_returns_bindingAbsent_after_disconnect_barrier()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "closed-seal");
        var actor = new ActorRef("actor-closed-seal", 1, "actors", RoutingId.From("actor-node"));
        var bound = Assert.IsType<ZLinkSessionActor>(
            await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
        );
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));
        var seal = ZLinkSessionRelocationWire.CreateSeal(
            actor.ActorId,
            actor.NodeRid,
            new ZLinkRemoteActorBoundSessionRoute(
                binding.SessionOwnerNodeRid,
                context.RoutingId!.Value,
                bound.BindingToken,
                binding.BindingGeneration,
                binding.ObjectGeneration,
                binding.AuthorityOwnerGeneration,
                binding.MeshName,
                binding.TargetNodeGeneration,
                binding.OwnerLeaseGeneration,
                binding.SessionOwnerNodeGeneration,
                0,
                binding.SessionOwnerId,
                binding.SessionOwnerLeaseGeneration
            ),
            ZLinkSessionRelocationContext.Create(
                Guid.NewGuid(),
                "source",
                1,
                actor.NodeRid,
                1,
                "v1"
            ),
            RoutingId.From("target"),
            3
        );
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disconnect = Task.Run(async () =>
        {
            runtime.UnbindSessionActor(actor.ActorId, context, bound.BindingToken);
            closed.SetResult();
            await release.Task;
        });
        try
        {
            await closed.Task;
            var response = await runtime.SealCanonicalSessionActorRouteAsync(
                binding.MeshName,
                seal,
                CancellationToken.None
            );
            var bytes = ZLinkServiceWireCodec.EncodeSessionRelocationSealed(response!.Value);
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSealed(
                    bytes,
                    out var decoded,
                    out _
                )
            );
            Assert.Equal(Pb.SessionSealResult.BindingAbsent, decoded.SealResult);
        }
        finally
        {
            release.TrySetResult();
            await disconnect;
        }
    }

    [Fact]
    public async Task FrameworkDiagnosticLogTests_BindingAbsent_records_are_per_participant_expire_and_do_not_route_new_bindings()
    {
        var time = new ControllableTimeProvider();
        var logger = new BlockingDiagnosticLogger<ZLinkSessionActorBindingTable>(
            "late_session_route_update "
        );
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            time,
            logger: logger
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "absent-current");
        var seal = BindingAbsentSeal("absent-actor", context);
        var absent = (await table.SealCanonicalRouteAsync(seal, CancellationToken.None))!.Value;
        Assert.Equal(Pb.SessionSealResult.BindingAbsent, absent.SealResult);
        Assert.Equal(0, time.ActiveTimerCount);
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(
                seal with
                {
                    Coordinator = seal.Coordinator with { OwnerId = "changed" },
                },
                CancellationToken.None
            )
        );

        var other = seal with
        {
            Actor = seal.Actor with { Actor = seal.Actor.Actor with { ActorId = "other-actor" } },
        };
        await BindSealParticipantAsync(table, runtime, other);
        var otherResult = (
            await table.SealCanonicalRouteAsync(other, CancellationToken.None)
        )!.Value;
        Assert.Equal(Pb.SessionSealResult.Sealed, otherResult.SealResult);
        Assert.Equal(1, time.ActiveTimerCount);
        await BindSealParticipantAsync(
            table,
            runtime,
            seal with
            {
                Session = seal.Session with { BindingGeneration = 6 },
            }
        );
        Assert.Equal(absent, await table.SealCanonicalRouteAsync(seal, CancellationToken.None));
        var late = BindingAbsentAbort(seal);
        var rejected = Task.Run(async () => await table.RouteCanonicalAsync(late, default));
        var log = await logger.AssertDeliveredWhileCompletingAsync(rejected);
        Assert.False(await rejected);
        Assert.Equal(LogLevel.Warning, log.Level);
        Assert.Equal(new EventId(28002, "late_session_route_update"), log.EventId);
        Assert.NotNull(await table.GetBindingAsync("absent-actor", "binding-6"));
        Assert.NotNull(await table.SealCanonicalRouteAsync(other, CancellationToken.None));
        Assert.True(await table.RouteCanonicalAsync(BindingAbsentAbort(other), default));
        Assert.Equal(0, time.ActiveTimerCount);

        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(17));
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(seal, CancellationToken.None)
        );
        Assert.False(await table.RouteCanonicalAsync(late, default));
        await table.ResetGenerationAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FrameworkDiagnosticLogTests_Closed_seal_retries_are_ignored_until_next_seal_or_binding_removal(
        bool commit
    )
    {
        var time = new ControllableTimeProvider();
        var logger = new BlockingDiagnosticLogger<ZLinkSessionActorBindingTable>(
            "late_session_relocation_seal "
        );
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            time,
            logger: logger
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "closed-current");
        var seal = BindingAbsentSeal("closed-actor", context);
        var binding = await BindSealParticipantAsync(table, runtime, seal);
        var first = await table.SealCanonicalRouteAsync(seal, CancellationToken.None);
        Assert.Equal(first, await table.SealCanonicalRouteAsync(seal, CancellationToken.None));
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(
                seal with
                {
                    Actor = seal.Actor with { OwnerLeaseGeneration = 18 },
                },
                CancellationToken.None
            )
        );
        var update = commit
            ? BindingAbsentAbort(seal) with
            {
                SenderRole = ZLinkRelocationRole.Target,
                Route = ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                    13,
                    14,
                    RoutingId.From("new-actor-owner"),
                    4,
                    18
                ),
            }
            : BindingAbsentAbort(seal);
        Assert.True(
            await table.RouteCanonicalAsync(
                update,
                new(RoutingId.From("new-actor-owner"), 4, "actors", 14, 18)
            )
        );
        var retry = Task.Run(async () =>
            await table.SealCanonicalRouteAsync(seal, CancellationToken.None)
        );
        var log = await logger.AssertDeliveredWhileCompletingAsync(retry);
        Assert.Null(await retry);
        Assert.Equal(LogLevel.Warning, log.Level);
        Assert.Equal(new EventId(28003, "late_session_relocation_seal"), log.EventId);
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(
                seal with
                {
                    Session = seal.Session with { BindingGeneration = 6 },
                },
                CancellationToken.None
            )
        );
        Assert.Equal(0, time.ActiveTimerCount);
        var next = seal with
        {
            RelocationId = new(2, 3),
            Actor = seal.Actor with { OwnerLeaseGeneration = commit ? 18UL : 17UL },
        };
        if (commit)
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await table.SealCanonicalRouteAsync(
                    next with
                    {
                        Actor = seal.Actor,
                    },
                    CancellationToken.None
                )
            );
        Assert.NotNull(await table.SealCanonicalRouteAsync(next, CancellationToken.None));
        Assert.False(await table.RouteCanonicalAsync(BindingAbsentAbort(seal), default));
        Assert.True(await table.RouteCanonicalAsync(BindingAbsentAbort(next), default));
        await table.UnbindAsync("closed-actor", binding.Context, binding.BindingToken);
        var absent = (await table.SealCanonicalRouteAsync(next, CancellationToken.None))!.Value;
        Assert.Equal(Pb.SessionSealResult.BindingAbsent, absent.SealResult);
        await table.ResetGenerationAsync();
    }

    [Fact]
    public async Task Seal_rejects_rebound_session_anywhere_on_owner_and_stale_owner_lease()
    {
        var time = new ControllableTimeProvider();
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            time
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "old-session");
        var seal = BindingAbsentSeal("rebound-actor", context);
        var old = await BindSealParticipantAsync(table, runtime, seal);
        await table.UnbindAsync("rebound-actor", old.Context, old.BindingToken);
        await BindSealParticipantAsync(
            table,
            runtime,
            seal with
            {
                Session = seal.Session with
                {
                    SessionRid = RoutingId.From("new-session"),
                    BindingGeneration = 6,
                },
            }
        );
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(seal, CancellationToken.None)
        );
        var current = seal with
        {
            Session = seal.Session with
            {
                SessionRid = RoutingId.From("new-session"),
                BindingGeneration = 6,
            },
        };
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(
                current with
                {
                    Actor = current.Actor with { OwnerLeaseGeneration = 16 },
                },
                CancellationToken.None
            )
        );
        Assert.NotNull(await table.SealCanonicalRouteAsync(current, CancellationToken.None));
        Assert.True(await table.RouteCanonicalAsync(BindingAbsentAbort(current), default));
        await table.ResetGenerationAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rebind_removes_the_previous_binding_seal_record(bool closed)
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            new ControllableTimeProvider()
        );
        var runtime = CreateRuntime();
        var seal = BindingAbsentSeal(
            "rebind-record",
            CreateSessionContext(runtime, "old-record-session")
        );
        await BindSealParticipantAsync(table, runtime, seal);
        await table.SealCanonicalRouteAsync(seal, CancellationToken.None);
        if (closed)
            Assert.True(await table.RouteCanonicalAsync(BindingAbsentAbort(seal), default));
        await BindSealParticipantAsync(
            table,
            runtime,
            seal with
            {
                Session = seal.Session with
                {
                    SessionRid = RoutingId.From("replacement-record-session"),
                    BindingGeneration = 6,
                },
            }
        );
        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await table.SealCanonicalRouteAsync(seal, CancellationToken.None)
        );
        await table.ResetGenerationAsync();
    }

    [Fact]
    public async Task Duplicate_42_joins_the_same_accepted_frame_drain()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            new ControllableTimeProvider()
        );
        var runtime = CreateRuntime();
        var seal = BindingAbsentSeal(
            "draining-seal",
            CreateSessionContext(runtime, "draining-seal-session")
        );
        var binding = await BindSealParticipantAsync(table, runtime, seal);
        Assert.True(
            (await table.AcceptAsync(seal.Actor.Actor.ActorId, binding.BindingToken)).Accepted
        );
        var first = table.SealCanonicalRouteAsync(seal, CancellationToken.None).AsTask();
        var duplicate = table.SealCanonicalRouteAsync(seal, CancellationToken.None).AsTask();
        try
        {
            Assert.False(first.IsCompleted);
            Assert.False(duplicate.IsCompleted);
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await table.SealCanonicalRouteAsync(
                    seal with
                    {
                        Session = seal.Session with { SessionOwnerId = "changed" },
                    },
                    CancellationToken.None
                )
            );
        }
        finally
        {
            await table.CompleteAcceptedAsync(seal.Actor.Actor.ActorId, binding.BindingToken);
            await Task.WhenAll(first, duplicate);
        }
        Assert.Equal(await first, await duplicate);
        Assert.True(await table.RouteCanonicalAsync(BindingAbsentAbort(seal), default));
        await table.ResetGenerationAsync();
    }

    private static ZLinkServiceWireCodec.SessionRelocationSealRecord BindingAbsentSeal(
        string actorId,
        ZLinkSessionContext context
    ) =>
        new(
            new(1, 3),
            new("source", 17, RoutingId.From("actor-node"), 3, "v1"),
            ZLinkRelocationRole.Source,
            new(new(actorId, 11), RoutingId.From("actor-node"), 3, 13, 17),
            new(
                RoutingId.From("session-owner"),
                7,
                "session-owner",
                11,
                context.RoutingId!.Value,
                5
            ),
            RoutingId.From("target"),
            3
        );

    private static ZLinkServiceWireCodec.SessionRelocationRouteRecord BindingAbsentAbort(
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    ) =>
        new(
            seal.RelocationId,
            seal.Coordinator,
            ZLinkRelocationRole.Source,
            seal.Actor.Actor,
            seal.Session,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(13)
        );

    private static async Task<ZLinkSessionBindingEntry> BindSealParticipantAsync(
        ZLinkSessionActorBindingTable table,
        ZLinkFrameworkRuntime runtime,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        ZLinkSessionContext? session = null
    )
    {
        var context =
            session ?? CreateSessionContext(runtime, new TestStream(seal.Session.SessionRid));
        var token = "binding-" + seal.Session.BindingGeneration;
        var route = SessionBindingRoute(seal.Actor.Actor.ActorId, seal.Actor.TargetNodeGeneration);
        var actor = new ZLinkSessionActor(
            context,
            route.Ref.ActorId,
            seal.Session.SessionRid,
            token
        );
        await table.BindAsync(
            ZLinkActorId.FromBoundary(route.Ref.ActorId, nameof(seal)),
            context,
            token,
            actor,
            seal.Session.BindingGeneration,
            route,
            seal.Session.SessionOwnerNodeGeneration,
            seal.Session.SessionOwnerNodeRid,
            seal.Session.SessionOwnerId,
            seal.Session.SessionOwnerLeaseGeneration
        );
        return (await table.GetBindingAsync(route.Ref.ActorId, token))!;
    }

    [Fact]
    public async Task Unbound_Submit_Failure_Does_Not_Fail_Binding_Mutation()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("unbound-submit-failure"));
        var context = CreateSessionContext(runtime, stream);
        var actor = new ActorRef("actor-a", 1, "actors", RoutingId.From("actor-node"));
        var bound = Assert.IsType<ZLinkSessionActor>(
            await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
        );
        stream.AcceptsWrites = false;

        runtime.UnbindSessionActor(actor.ActorId, context, bound.BindingToken);

        Assert.Empty(context.Actors.Bound);
        Assert.False(runtime.TryGetSessionActorBinding(actor.ActorId, context, out _));
        Assert.Equal(3, stream.ControlWrites.Count);
    }

    [Fact]
    public async Task Actor_Request_Yields_While_Registry_State_Is_Busy()
    {
        await using var lane = new ZLinkStateLane();
        var registry = new ZLinkActorSessionRegistry(lane: lane);
        var router = new ZLinkActorDispatchRouter(
            CreateRuntime(),
            registry,
            static (_, _) => throw new InvalidOperationException()
        );
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = lane.RunAsync(async () =>
            {
                entered.SetResult();
                await release.Task;
            })
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        using var payload = Message.From(new byte[] { 1 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "ActorPingReq",
            ZlinkStreamMetadata.Empty
        );
        var yielded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var request = Task.Run(async () =>
        {
            var operation = router.SubmitForReplyAsync(
                "missing",
                header,
                payload,
                false,
                CancellationToken.None
            );
            yielded.SetResult();
            await operation;
        });
        try
        {
            await yielded.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(request.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            await held;
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request);
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        }
    }

    [Fact]
    public async Task Bound_Actor_Relay_Yields_While_Binding_State_Is_Busy()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-busy-binding");
        var actor = new ZLinkSessionActor(
            context,
            "actor-busy-binding",
            RoutingId.From("session-busy-binding"),
            "missing"
        );
        var lane = runtime._actorBoundSessionCoordinator._sessionBindings._lane;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = lane.RunAsync(async () =>
            {
                entered.SetResult();
                await release.Task;
            })
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        using var payload = Message.From(new byte[] { 1 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "ActorPingReq",
            ZlinkStreamMetadata.Empty
        );
        var yielded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var request = Task.Run(async () =>
        {
            var operation = context.ActorCoordinator.RelayToActorAsync(
                actor,
                header,
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );
            yielded.SetResult();
            await operation;
        });
        try
        {
            await yielded.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(request.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            await held;
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => request);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
    }

    [Fact]
    public async Task BindingSlotsAreStableUniqueAndPopulateDispatchActor()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-slots"));
        var context = CreateSessionContext(runtime, stream);
        var firstRef = new ActorRef("actor-slot-a", 1, "actors", RoutingId.From("actor-a"));
        var secondRef = new ActorRef("actor-slot-b", 1, "actors", RoutingId.From("actor-b"));

        var first = await BindWithDescriptorFixtureAsync(context, firstRef, CancellationToken.None);
        var repeated = await BindWithDescriptorFixtureAsync(
            context,
            firstRef,
            CancellationToken.None
        );
        var second = await BindWithDescriptorFixtureAsync(
            context,
            secondRef,
            CancellationToken.None
        );

        Assert.Same(first, repeated);
        var firstActor = Assert.IsType<ZLinkSessionActor>(first);
        var secondActor = Assert.IsType<ZLinkSessionActor>(second);
        Assert.NotEqual(firstActor.Slot, secondActor.Slot);
        Assert.Equal(
            [
                "$zlink.actor.bound",
                "$zlink.actor.generation",
                "$zlink.actor.bound",
                "$zlink.actor.generation",
            ],
            stream.Headers.Select(header => header.Name)
        );
        AssertGenerationControl(stream.ControlWrites[1].Payload, firstActor.Slot);
        AssertGenerationControl(stream.ControlWrites[3].Payload, secondActor.Slot);

        static void AssertGenerationControl(byte[] frame, ushort slot)
        {
            Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out _, out var payload));
            Assert.Equal(5, payload.Length);
            Assert.Equal(1, payload[0]);
            Assert.Equal(slot, BinaryPrimitives.ReadUInt16BigEndian(payload[1..]));
            Assert.Equal(1, BinaryPrimitives.ReadUInt16BigEndian(payload[3..]));
        }

        var dispatch = Assert.IsType<ZLinkSessionDispatchContext>(
            context.EnterDispatch(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.HasActorSlot,
                    null,
                    "actor.inbound",
                    ZlinkStreamMetadata.Empty,
                    ActorSlot: firstActor.Slot
                )
            )
        );
        Assert.Same(first, dispatch.Actor);
        context.ExitDispatch();

        Assert.True(runtime.TryGetSessionActorBinding(firstRef.ActorId, context, out var binding));
        runtime.UnbindSessionActor(firstRef.ActorId, context, binding.BindingToken);
        dispatch = Assert.IsType<ZLinkSessionDispatchContext>(
            context.EnterDispatch(
                new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    "session.unbound",
                    ZlinkStreamMetadata.Empty
                )
            )
        );
        Assert.Null(dispatch.Actor);
        context.ExitDispatch();
        Assert.Equal(5, stream.ControlWrites.Count);
    }

    [Fact]
    public void ActorSlotExhaustionIsInvalidOperation()
    {
        var registry = new ZLinkSessionActorBindingRegistry(CreateRuntime());
        for (var slot = 1; slot <= ushort.MaxValue; slot++)
            Assert.Equal((ushort)slot, registry.ReserveSlot());

        var failure = Assert.Throws<ZLinkFrameworkException>(() => registry.ReserveSlot());

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
    }

    [Fact]
    public async Task InvalidActorRefBindingDoesNotConsumeActorSlot()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-slot-failure"));
        var context = CreateSessionContext(runtime, stream);
        var validShape = new ActorRef(
            "actor-invalid",
            1,
            "actors",
            RoutingId.From("actor-invalid")
        );
        var invalidActor = default(ActorRef) with
        {
            ActorId = validShape.ActorId,
            MeshName = validShape.MeshName,
            NodeRid = validShape.NodeRid,
        };

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            BindWithDescriptorFixtureAsync(context, invalidActor, CancellationToken.None).AsTask()
        );
        var committed = await BindWithDescriptorFixtureAsync(
            context,
            new ActorRef("actor-committed", 1, "actors", RoutingId.From("actor-committed")),
            CancellationToken.None
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, failure.Kind);
        Assert.Equal((ushort)1, Assert.IsType<ZLinkSessionActor>(committed).Slot);
    }

    [Fact]
    public async Task Session_Send_Submit_Reports_Terminal_Transport_Refusal()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"), acceptsWrites: false);
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await context.Client.Send(new SessionPush("value")).Async()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(SendFlags.None, stream.LastWriteFlags);
    }

    [Fact]
    public async Task Session_Reply_Claims_The_Reply_Token_Once()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        _ = context.EnterDispatch(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Json,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                "SessionRequest",
                ZlinkStreamMetadata.Empty
            )
        );
        await context.Client.Reply(new SessionPush("accepted")).Async();
        Assert.Single(stream.Writes);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            context.Client.Reply(new SessionPush("duplicate")).Async().AsTask()
        );
    }

    [Fact]
    public async Task RebindingSameCurrentRefReturnsExistingBinding()
    {
        var runtime = CreateRuntime();
        var context = new ZLinkSessionContext(
            runtime,
            new TestStream(RoutingId.From("session-node")),
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));

        var first = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(
            runtime.TryGetSessionActorBinding(actor.ActorId, context, out var firstBinding)
        );

        var existing = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.Same(first, existing);
        Assert.True(
            runtime.TryGetSessionActorBinding(actor.ActorId, context, out var unchangedBinding)
        );
        Assert.Equal(firstBinding.BindingToken, unchangedBinding.BindingToken);
        Assert.Equal(firstBinding.BindingGeneration, unchangedBinding.BindingGeneration);

        var rebound = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.Same(first, rebound);
        Assert.True(
            runtime.TryGetSessionActorBinding(actor.ActorId, context, out var reboundBinding)
        );
        Assert.Equal(firstBinding.BindingToken, reboundBinding.BindingToken);
        Assert.Equal(firstBinding.BindingGeneration, reboundBinding.BindingGeneration);
    }

    [Fact]
    public async Task BindOrGetActorAsync_Rebinds_When_Generation_Changes_For_Same_ActorId()
    {
        var runtime = CreateRuntime();
        var context = new ZLinkSessionContext(
            runtime,
            new TestStream(RoutingId.From("session-node")),
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );

        var firstRef = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        var secondRef = new ActorRef("actor-1", 2, "actors", RoutingId.From("actor-node"));

        var first = await BindWithDescriptorFixtureAsync(context, firstRef, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding("actor-1", context, out var firstSession));
        var firstToken = firstSession.BindingToken;

        var second = await BindWithDescriptorFixtureAsync(
            context,
            secondRef,
            CancellationToken.None
        );

        Assert.NotSame(first, second);
        Assert.Equal(secondRef, second.Ref);
        Assert.Single(context.Actors.Bound);
        Assert.DoesNotContain(first, context.Actors.Bound);
        Assert.False(runtime.TryGetSessionActorContext("actor-1", firstToken, out _));
        Assert.True(runtime.TryGetSessionActorBinding("actor-1", context, out var secondSession));
        Assert.NotEqual(firstToken, secondSession.BindingToken);
        Assert.True(
            runtime.TryGetSessionActorContext(
                "actor-1",
                secondSession.BindingToken,
                out var reboundContext
            )
        );
        Assert.Same(context, reboundContext);
    }

    [Fact]
    public async Task Local_Actor_Bound_Session_Send_Uses_The_Bound_Stream()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);

        using var payload = Message.From(ActorFrame([1, 2, 3]));
        Assert.True(runtime.TryGetActorBoundSession(actor.ActorId, out var binding));
        var result = await runtime.SendActorBoundSessionIfCurrentAsync(
            actor.ActorId,
            binding.BindingToken,
            [payload],
            CancellationToken.None
        );
        Assert.Equal(ZLinkOneWaySubmitStatus.Submitted, result.Status);

        var frame = Assert.Single(stream.Writes);
        Assert.NotEmpty(frame.Payload);
    }

    [Fact]
    public async Task Queued_claimed_reply_finishes_without_delivery_when_binding_is_removed()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var entry));
        var writes = stream.Writes.Count;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocker = entry.EgressLane.RunAsync(() =>
        {
            entered.SetResult();
            return new ValueTask(release.Task);
        });
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var reply = runtime
                ._actorBoundSessionCoordinator._sessionBindings.DeliverReplyAsync(
                    actor.ActorId,
                    entry,
                    ActorFrame([1, 2, 3])
                )
                .AsTask();
            await WaitUntilAsync(() => entry.EgressLane.QueuedWorkCount == 1 || reply.IsCompleted);
            Assert.Equal(1, entry.EgressLane.QueuedWorkCount);
            await runtime.UnbindSessionActorAsync(actor.ActorId, context, entry.BindingToken);

            var result = await reply.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.Equal(ZLinkSessionOutboundAdmissionKind.WrongSession, result.Kind);
            Assert.Equal(0, entry.EgressLane.QueuedWorkCount);
            Assert.Equal(writes, stream.Writes.Count);
        }
        finally
        {
            release.TrySetResult();
            await blocker;
        }
    }

    [Fact]
    public async Task Remote_Actor_Reply_Uses_The_Preserved_Session_Request_Route()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-remote-reply", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));
        var replyCapability = runtime.TrackRemoteSessionActorRequest(
            actor.ActorId,
            requestId: 17,
            binding.BindingToken
        );
        var replyFrame = ActorFrame([4, 5, 6]);

        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            requestId: 17,
            flags: ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            replyCapability,
            sourceNodeRid: actor.NodeRid,
            responderNodeRid: actor.NodeRid,
            replyFrame,
            CancellationToken.None
        );

        var written = Assert.Single(stream.Writes);
        Assert.Equal(new byte[] { 4, 5, 6 }, written.Payload);
    }

    [Fact]
    public async Task Remote_Actor_Reply_Rejects_Unknown_Flags_And_Source()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-reply-fence", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));

        var wrongFlagsCapability = runtime.TrackRemoteSessionActorRequest(
            actor.ActorId,
            21,
            binding.BindingToken
        );
        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            21,
            flags: 0,
            wrongFlagsCapability,
            actor.NodeRid,
            actor.NodeRid,
            [1],
            CancellationToken.None
        );
        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            21,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            wrongFlagsCapability,
            actor.NodeRid,
            actor.NodeRid,
            ActorFrame([3]),
            CancellationToken.None
        );

        var wrongSourceCapability = runtime.TrackRemoteSessionActorRequest(
            actor.ActorId,
            22,
            binding.BindingToken
        );
        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            22,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            wrongSourceCapability,
            RoutingId.From("forged-node"),
            actor.NodeRid,
            [2],
            CancellationToken.None
        );
        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            22,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            wrongSourceCapability,
            actor.NodeRid,
            actor.NodeRid,
            ActorFrame([4]),
            CancellationToken.None
        );

        Assert.Equal(2, stream.Writes.Count);
        Assert.Equal(new byte[] { 3 }, stream.Writes[0].Payload);
        Assert.Equal(new byte[] { 4 }, stream.Writes[1].Payload);
    }

    [Fact]
    public async Task Concurrent_Duplicate_Remote_Replies_Write_One_Terminal_Frame()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-reply-once", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));
        Assert.True(runtime.TryAcceptSessionActorFrame(actor.ActorId, binding.BindingToken, out _));
        Assert.True(runtime.TryAcceptSessionActorFrame(actor.ActorId, binding.BindingToken, out _));
        var capability = runtime.TrackRemoteSessionActorRequest(
            actor.ActorId,
            24,
            binding.BindingToken
        );
        _ = runtime.TrackRemoteSessionActorRequest(actor.ActorId, 26, binding.BindingToken);

        Task DeliverAsync() =>
            runtime
                .DeliverRemoteActorReplyAsync(
                    actor.ActorId,
                    24,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    capability,
                    actor.NodeRid,
                    actor.NodeRid,
                    ActorFrame([5]),
                    CancellationToken.None
                )
                .AsTask();

        await Task.WhenAll(Task.Run(DeliverAsync), Task.Run(DeliverAsync));
        Assert.Single(stream.Writes);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var afterReply));
        Assert.Equal(1, afterReply.ActiveFrames);
        runtime.CompleteRemoteSessionActorRequest(
            actor.ActorId,
            binding.ObjectGeneration,
            binding.BindingToken,
            26
        );
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var completed));
        Assert.Equal(0, completed.ActiveFrames);
    }

    [Fact]
    public async Task Expired_Request_Timer_Does_Not_Remove_A_Replacement_Correlation()
    {
        var time = new ControllableTimeProvider();
        var runtime = CreateRuntime(
            defaultRequestTimeout: TimeSpan.FromMilliseconds(80),
            timeProvider: time
        );
        var stream = new TestStream(RoutingId.From("session-timeout"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef(
            "actor-request-timeout",
            1,
            "actors",
            RoutingId.From("actor-node")
        );
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));

        _ = runtime.TrackRemoteSessionActorRequest(actor.ActorId, 23, binding.BindingToken);
        runtime.CompleteRemoteSessionActorRequest(
            actor.ActorId,
            binding.ObjectGeneration,
            binding.BindingToken,
            23
        );
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(40));
        var replacementCapability = runtime.TrackRemoteSessionActorRequest(
            actor.ActorId,
            23,
            binding.BindingToken
        );
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(40));
        await Task.Yield();

        await runtime.DeliverRemoteActorReplyAsync(
            actor.ActorId,
            23,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            replacementCapability,
            actor.NodeRid,
            actor.NodeRid,
            ActorFrame([6]),
            CancellationToken.None
        );
        Assert.Single(stream.Writes);
    }

    [Fact]
    public async Task Rebind_Succeeds_When_Previous_Unbound_Control_Is_Refused()
    {
        var runtime = CreateRuntime();
        var retiredFailures = new List<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += retiredFailures.Add;
        var previousStream = new TestStream(RoutingId.From("session-previous-unbound"));
        var previousContext = CreateSessionContext(runtime, previousStream);
        var actor = new ActorRef("actor-rebind-unbound", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(previousContext, actor, CancellationToken.None);
        Assert.True(
            runtime.TryGetSessionActorBinding(
                actor.ActorId,
                previousContext,
                out var previousBinding
            )
        );

        previousStream.AcceptsWrites = false;
        var replacementStream = new TestStream(RoutingId.From("session-replacement-unbound"));
        var replacementContext = CreateSessionContext(runtime, replacementStream);
        var replacement = await BindWithDescriptorFixtureAsync(
            replacementContext,
            actor,
            CancellationToken.None
        );

        Assert.NotNull(replacement);
        Assert.Equal(3, previousStream.ControlWrites.Count);
        Assert.Equal(2, replacementStream.ControlWrites.Count);
        Assert.True(
            runtime.TryGetSessionActorBinding(actor.ActorId, replacementContext, out var current)
        );
        Assert.Equal(replacementContext, current.Context);
        Assert.NotEqual(previousBinding.BindingToken, current.BindingToken);
        Assert.Equal(
            ZlinkSubmitException.ErrorCode.NotConnected,
            Assert.IsType<ZlinkSubmitException>(Assert.Single(retiredFailures)).Result
        );
    }

    [Fact]
    public async Task Rebind_Removes_The_Previous_Generation_Pending_Request()
    {
        var runtime = CreateRuntime();
        var previousStream = new TestStream(RoutingId.From("session-previous"));
        var previousContext = new ZLinkSessionContext(
            runtime,
            previousStream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var previousActor = new ActorRef(
            "actor-recreated",
            1,
            "actors",
            RoutingId.From("actor-node-old")
        );
        await BindWithDescriptorFixtureAsync(
            previousContext,
            previousActor,
            CancellationToken.None
        );
        Assert.True(
            runtime.TryGetSessionActorBinding(
                previousActor.ActorId,
                previousContext,
                out var previousBinding
            )
        );
        var previousCapability = runtime.TrackRemoteSessionActorRequest(
            previousActor.ActorId,
            requestId: 2,
            previousBinding.BindingToken
        );

        var replacementStream = new TestStream(RoutingId.From("session-replacement"));
        var replacementContext = new ZLinkSessionContext(
            runtime,
            replacementStream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var replacementActor = new ActorRef(
            previousActor.ActorId,
            2,
            "actors",
            RoutingId.From("actor-node-new")
        );
        await BindWithDescriptorFixtureAsync(
            replacementContext,
            replacementActor,
            CancellationToken.None
        );
        Assert.True(
            runtime.TryGetSessionActorBinding(
                replacementActor.ActorId,
                replacementContext,
                out var replacementBinding
            )
        );
        Assert.NotEqual(previousBinding.BindingToken, replacementBinding.BindingToken);
        Assert.Equal(2UL, replacementBinding.ObjectGeneration);

        var replacementCapability = runtime.TrackRemoteSessionActorRequest(
            replacementActor.ActorId,
            requestId: 2,
            replacementBinding.BindingToken
        );
        Assert.NotEqual(previousCapability, replacementCapability);

        await runtime.DeliverRemoteActorReplyAsync(
            previousActor.ActorId,
            requestId: 2,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            previousCapability,
            previousActor.NodeRid,
            previousActor.NodeRid,
            [1],
            CancellationToken.None
        );
        Assert.Empty(previousStream.Writes);
        Assert.Empty(replacementStream.Writes);

        await runtime.DeliverRemoteActorReplyAsync(
            replacementActor.ActorId,
            requestId: 2,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            replacementCapability,
            replacementActor.NodeRid,
            replacementActor.NodeRid,
            ActorFrame([2]),
            CancellationToken.None
        );
        Assert.Empty(previousStream.Writes);
        Assert.Single(replacementStream.Writes);
        Assert.Equal(new byte[] { 2 }, replacementStream.Writes[0].Payload);
    }

    [Fact]
    public async Task Remote_Actor_Request_Timeout_Releases_The_Pending_Key()
    {
        var time = new ControllableTimeProvider();
        var runtime = CreateRuntime(
            defaultRequestTimeout: TimeSpan.FromMilliseconds(20),
            timeProvider: time
        );
        var context = CreateSessionContext(runtime, "session-timeout-release");
        var actor = new ActorRef(
            "actor-timeout-release",
            1,
            "actors",
            RoutingId.From("actor-node")
        );
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var binding));

        Assert.True(runtime.TryAcceptSessionActorFrame(actor.ActorId, binding.BindingToken, out _));
        _ = runtime.TrackRemoteSessionActorRequest(actor.ActorId, 25, binding.BindingToken);
        time.AdvanceMonotonic(TimeSpan.FromMilliseconds(20));
        await WaitUntilAsync(() =>
            runtime.TryGetSessionActorBinding(actor.ActorId, context, out var current)
            && current.ActiveFrames == 0
        );
        _ = runtime.TrackRemoteSessionActorRequest(actor.ActorId, 25, binding.BindingToken);
        runtime.CompleteRemoteSessionActorRequest(
            actor.ActorId,
            binding.ObjectGeneration,
            binding.BindingToken,
            25
        );
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline =
            System.Diagnostics.Stopwatch.GetTimestamp()
            + 5 * System.Diagnostics.Stopwatch.Frequency;
        while (!condition())
        {
            if (System.Diagnostics.Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("The session actor condition was not reached.");
            await Task.Yield();
        }
    }

    [Fact]
    public async Task Stale_Local_Actor_Binding_Does_Not_Fall_Through_To_Native_Routing()
    {
        var runtime = CreateRuntime();
        runtime.BindActorSession(
            "actor-1",
            null,
            RoutingId.From("session-rid"),
            "local-binding-token",
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            ownerLeaseGeneration: 1
        );
        using var payload = Message.From(new byte[] { 1, 2, 3 });

        var exception = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await runtime
                .SendActorBoundSessionIfCurrentAsync(
                    "actor-1",
                    "local-binding-token",
                    [payload],
                    CancellationToken.None
                )
                .EnsureAcceptedAsync("Bound Session send")
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, exception.Kind);
    }

    [Fact]
    public void Bound_Session_Cleanup_Is_Isolated_Per_Runtime_When_Session_Rids_Match()
    {
        var runtimeA = CreateRuntime();
        var runtimeB = CreateRuntime();
        var sharedSessionRid = RoutingId.From("shared-session");
        var token = ZLinkActorBoundSessionBindingToken.Native(sharedSessionRid);
        runtimeA.BindActorSession(
            "actor-a",
            null,
            sharedSessionRid,
            token,
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            ownerLeaseGeneration: 1
        );
        runtimeB.BindActorSession(
            "actor-b",
            null,
            sharedSessionRid,
            token,
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            meshName: "actors",
            ownerLeaseGeneration: 1
        );

        Assert.True(runtimeA.TryGetActorBoundSession("actor-a", out _));
        Assert.True(runtimeB.TryGetActorBoundSession("actor-b", out _));

        runtimeA.CleanupActorSessionsForSession(sharedSessionRid);

        Assert.False(runtimeA.TryGetActorBoundSession("actor-a", out _));
        Assert.True(runtimeB.TryGetActorBoundSession("actor-b", out var remaining));
        Assert.Equal(sharedSessionRid, remaining.SessionRid);
    }

    [Fact]
    public async Task Stale_Session_Disconnect_Does_Not_Notify_Or_Clear_The_Replacement_Binding()
    {
        var runtime = CreateRuntime();
        var firstContext = CreateSessionContext(runtime, "session-old");
        var replacementContext = CreateSessionContext(runtime, "session-new");
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        var oldBinding = await BindWithDescriptorFixtureAsync(
            firstContext,
            actor,
            CancellationToken.None
        );
        _ = await BindWithDescriptorFixtureAsync(replacementContext, actor, CancellationToken.None);
        Assert.True(
            runtime.TryGetSessionActorBinding(
                actor.ActorId,
                replacementContext,
                out var replacement
            )
        );

        await oldBinding.NotifyDisconnectedAsync();

        Assert.True(
            runtime.TryGetSessionActorBinding(actor.ActorId, replacementContext, out var current)
        );
        Assert.Equal(replacement.BindingToken, current.BindingToken);
        Assert.True(
            runtime.TryGetSessionActorContext(
                actor.ActorId,
                current.BindingToken,
                out var currentContext
            )
        );
        Assert.Same(replacementContext, currentContext);
    }

    [Fact]
    public void Remote_Disconnect_Removes_Only_The_Exact_Stored_Binding_Route()
    {
        var runtime = CreateRuntime();
        var actorId = "actor-remote-disconnect";
        var sessionNodeRid = RoutingId.From("session-node");
        var sessionRid = RoutingId.From("session-rid");
        runtime.BindActorSession(
            actorId,
            sessionNodeRid,
            sessionRid,
            "current-binding",
            bindingGeneration: 7,
            objectGeneration: 3,
            authorityOwnerGeneration: 5,
            meshName: "actors",
            targetNodeGeneration: 11,
            ownerLeaseGeneration: 13,
            sessionOwnerNodeGeneration: 17
        );
        var state = runtime.GetOrCreateActorState(actorId);
        Assert.True(runtime.TryGetActorBoundSession(actorId, out var current));
        using var stalePayload = Message.From(
            ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                RoutingId.From("different-session-owner"),
                current.SessionOwnerNodeGeneration,
                current.BindingGeneration
            )
        );

        Assert.False(
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                stalePayload,
                out _,
                out _
            )
        );
        Assert.True(runtime.TryGetActorBoundSession(actorId, out var retained));
        Assert.Equal("current-binding", retained.BindingToken);

        using var wrongGenerationPayload = Message.From(
            ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                sessionNodeRid,
                current.SessionOwnerNodeGeneration,
                current.BindingGeneration + 1
            )
        );
        Assert.False(
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                wrongGenerationPayload,
                out _,
                out _
            )
        );
        Assert.True(runtime.TryGetActorBoundSession(actorId, out _));

        using var emptyPayload = Message.From(Array.Empty<byte>());
        Assert.False(
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                emptyPayload,
                out _,
                out _
            )
        );

        using var exactPayload = Message.From(
            ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(
                sessionNodeRid,
                current.SessionOwnerNodeGeneration,
                current.BindingGeneration
            )
        );
        Assert.True(
            ZLinkActorBoundSessionRelay.TryValidateDisconnectedBinding(
                state,
                exactPayload,
                out var exactBindingToken,
                out _
            )
        );
        Assert.True(runtime.TryGetActorBoundSession(actorId, out _));
        runtime.RemoveActorSessionBinding(actorId, exactBindingToken);
        Assert.False(runtime.TryGetActorBoundSession(actorId, out _));
    }

    [Fact]
    public async Task Rebind_Fences_Stale_Relay_And_Late_Disconnect_Without_Affecting_Other_Actors()
    {
        var runtime = CreateRuntime();
        var sessionA = CreateSessionContext(runtime, "session-a");
        var sessionB = CreateSessionContext(runtime, "session-b");
        var actorX = new ActorRef("actor-x", 7, "actors", RoutingId.From("actor-node"));
        var actorA = new ActorRef("actor-a", 1, "actors", RoutingId.From("actor-node"));
        var actorB = new ActorRef("actor-b", 1, "actors", RoutingId.From("actor-node"));
        var stale = await BindWithDescriptorFixtureAsync(sessionA, actorX, CancellationToken.None);
        _ = await BindWithDescriptorFixtureAsync(sessionA, actorA, CancellationToken.None);
        _ = await BindWithDescriptorFixtureAsync(sessionB, actorB, CancellationToken.None);
        var current = await BindWithDescriptorFixtureAsync(
            sessionB,
            actorX,
            CancellationToken.None
        );
        using var payload = Message.From(new byte[] { 1, 2, 3 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            ZlinkStreamHeaderFlags.None,
            null,
            "ActorPing",
            ZlinkStreamMetadata.Empty
        );

        var staleRelay = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sessionA.ActorCoordinator.RelayToActorAsync(
                stale,
                header,
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, staleRelay.Kind);

        await stale.NotifyDisconnectedAsync();

        Assert.Null(sessionA.ActorCoordinator.FindActor(actorX.ActorId));
        Assert.Same(current, sessionB.ActorCoordinator.FindActor(actorX.ActorId));
        Assert.NotNull(sessionA.ActorCoordinator.FindActor(actorA.ActorId));
        Assert.NotNull(sessionB.ActorCoordinator.FindActor(actorB.ActorId));
        Assert.True(
            runtime.TryGetSessionActorBinding(actorX.ActorId, sessionB, out var currentBinding)
        );
        Assert.True(
            runtime.TryGetSessionActorContext(
                actorX.ActorId,
                currentBinding.BindingToken,
                out var currentContext
            )
        );
        Assert.Same(sessionB, currentContext);
        Assert.Equal(actorX.ObjectGeneration, current.Ref.ObjectGeneration);
    }

    [Fact]
    public void Remote_Bound_Relay_Requires_The_Current_Session_Node_And_Session_Rid()
    {
        var currentNode = RoutingId.From("session-node-b");
        var currentSession = RoutingId.From("session-b");
        var binding = new ZLinkActorBoundSession(
            currentNode,
            currentSession,
            "binding-b",
            BindingGeneration: 2,
            ObjectGeneration: 7,
            AuthorityOwnerGeneration: 3,
            MeshName: ZLinkMeshName.FromBoundary("actors", "meshName"),
            TargetNodeGeneration: 4,
            OwnerLeaseGeneration: 5,
            SessionOwnerNodeGeneration: 6,
            AcceptedHighWater: 0
        );

        Assert.True(
            ZLinkActorBoundSessionRelay.MatchesRelaySource(binding, currentNode, currentSession)
        );
        Assert.False(
            ZLinkActorBoundSessionRelay.MatchesRelaySource(
                binding,
                RoutingId.From("session-node-a"),
                currentSession
            )
        );
        Assert.False(
            ZLinkActorBoundSessionRelay.MatchesRelaySource(
                binding,
                currentNode,
                RoutingId.From("session-a")
            )
        );
    }

    [Fact]
    public async Task Physical_Disconnect_Uses_A_Fixed_AllSettled_Snapshot_And_Cleans_Every_Binding()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-physical-disconnect");
        var actorA = new ActorRef("actor-a", 3, "actors", RoutingId.From("actor-node"));
        var actorB = new ActorRef("actor-b", 5, "actors", RoutingId.From("actor-node"));
        _ = await BindWithDescriptorFixtureAsync(context, actorA, CancellationToken.None);
        _ = await BindWithDescriptorFixtureAsync(context, actorB, CancellationToken.None);
        var actorAState = runtime.GetOrCreateActorState(actorA.ActorId);
        var actorBState = runtime.GetOrCreateActorState(actorB.ActorId);

        await context.ActorCoordinator.CleanupAsync(context, CancellationToken.None);

        Assert.Empty(context.Actors.Bound);
        Assert.False(runtime.TryGetSessionActorBinding(actorA.ActorId, context, out _));
        Assert.False(runtime.TryGetSessionActorBinding(actorB.ActorId, context, out _));
        Assert.Same(actorAState, runtime.GetOrCreateActorState(actorA.ActorId));
        Assert.Same(actorBState, runtime.GetOrCreateActorState(actorB.ActorId));
    }

    [Fact]
    public async Task New_Object_Generation_Requires_An_Explicit_Bind()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-generation-fence");
        var generationOne = new ActorRef(
            "actor-generation",
            1,
            "actors",
            RoutingId.From("actor-node-a")
        );
        var generationTwo = new ActorRef(
            "actor-generation",
            2,
            "actors",
            RoutingId.From("actor-node-b")
        );
        var original = await BindWithDescriptorFixtureAsync(
            context,
            generationOne,
            CancellationToken.None
        );

        var explicitReplacement = await BindWithDescriptorFixtureAsync(
            context,
            generationTwo,
            CancellationToken.None
        );

        Assert.NotSame(original, explicitReplacement);
        Assert.Equal((ulong)2, explicitReplacement.Ref.ObjectGeneration);
        Assert.Null(
            context.Actors.Bound.SingleOrDefault(actor => ReferenceEquals(actor, original))
        );
        Assert.Same(explicitReplacement, Assert.Single(context.Actors.Bound));
    }

    [Fact]
    public async Task Failed_Exact_Rebind_Preserves_The_Previous_Terminal_Binding()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-rebind-rollback");
        var previous = new ActorRef("actor-rebind", 1, "actors", RoutingId.From("actor-node-a"));
        var replacement = new ActorRef(
            previous.ActorId,
            2,
            "actors",
            RoutingId.From("actor-node-b")
        );
        var bound = await BindWithDescriptorFixtureAsync(context, previous, CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            BindWithDescriptorFixtureAsync(context, replacement, cancellation.Token).AsTask()
        );

        Assert.Same(bound, Assert.Single(context.Actors.Bound));
        Assert.Equal(previous, bound.Ref);
        Assert.True(runtime.TryGetSessionActorBinding(previous.ActorId, context, out var retained));
        Assert.Equal(previous.ObjectGeneration, retained.ObjectGeneration);
    }

    [Fact]
    public async Task LogicalDisconnectEndsOnlyTheSessionOwnerBinding()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "logical-session");
        var actor = new ActorRef("logical-actor", 1, "actors", RoutingId.From("logical-node"));
        var bound = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        // The descriptor fixture has no MeshNode to deliver a notification.
        await Assert.ThrowsAnyAsync<Exception>(() => bound.NotifyDisconnectedAsync().AsTask());
        Assert.Empty(context.Actors.Bound);
        Assert.True(runtime.TryGetActorBoundSession(actor.ActorId, out _));
    }

    [Fact]
    public async Task SessionBindingPublicationFollowsTheAcceptedIdentity()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-publication");
        var actor = new ActorRef("actor-publication", 1, "actors", RoutingId.From("actor-node"));
        using var cancellation = new CancellationTokenSource();
        var retirements = 0;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            context
                .ActorCoordinator.BindOrGetActorAsync(
                    context,
                    actor,
                    async (session, target, attempt, started, token) =>
                    {
                        var accepted = await ConfirmWithDescriptorFixture(
                            session,
                            target,
                            attempt,
                            started,
                            token
                        );
                        Assert.True(runtime.TryGetActorBoundSession(actor.ActorId, out _));
                        attempt.OnUnpublished(() =>
                        {
                            retirements++;
                            runtime.UnbindActorSession(actor.ActorId, accepted.BindingToken);
                            return ValueTask.CompletedTask;
                        });
                        cancellation.Cancel();
                        return accepted;
                    },
                    cancellation.Token
                )
                .AsTask()
        );
        Assert.Equal(1, retirements);
        Assert.False(runtime.TryGetActorBoundSession(actor.ActorId, out _));
        Assert.Empty(context.Actors.Bound);
    }

    [Fact]
    public async Task Concurrent_Find_Never_Observes_A_Release_To_Bind_Gap()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-rebind-reader");
        var nodeRid = RoutingId.From("actor-node");
        _ = await BindWithDescriptorFixtureAsync(
            context,
            new ActorRef("actor-rebind-reader", 1, "actors", nodeRid),
            CancellationToken.None
        );
        var replacing = true;
        var reader = Task.Run(() =>
        {
            while (Volatile.Read(ref replacing))
                Assert.NotNull(context.ActorCoordinator.FindActor("actor-rebind-reader"));
        });

        for (ulong generation = 2; generation <= 64; generation++)
            _ = await BindWithDescriptorFixtureAsync(
                context,
                new ActorRef("actor-rebind-reader", generation, "actors", nodeRid),
                CancellationToken.None
            );
        Volatile.Write(ref replacing, false);
        await reader;

        Assert.Equal((ulong)64, Assert.Single(context.Actors.Bound).Ref.ObjectGeneration);
    }

    [Fact]
    public async Task Exact_Rebind_Replaces_A_Remote_Route_With_The_Local_Node_Route()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-local-node");
        var remote = new ActorRef(
            "actor-remote-to-local",
            1,
            "actors",
            RoutingId.From("remote-node")
        );
        var local = new ActorRef(remote.ActorId, 2, "actors", RoutingId.From("session-local-node"));
        _ = await BindWithDescriptorFixtureAsync(context, remote, CancellationToken.None);

        var rebound = await BindWithDescriptorFixtureAsync(context, local, CancellationToken.None);

        Assert.Equal(local, rebound.Ref);
        Assert.Equal(local, Assert.Single(context.Actors.Bound).Ref);
        Assert.True(runtime.TryGetSessionActorBinding(local.ActorId, context, out var exact));
        Assert.Equal(local.ObjectGeneration, exact.ObjectGeneration);
        Assert.Equal(local.MeshName, exact.MeshName);
    }

    [Fact]
    public async Task Concurrent_Exact_Replacements_Are_Serialized_Per_Actor()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-concurrent-rebind");
        var original = new ActorRef(
            "actor-concurrent-rebind",
            1,
            "actors",
            RoutingId.From("node-o")
        );
        _ = await BindWithDescriptorFixtureAsync(context, original, CancellationToken.None);
        var candidateA = new ActorRef(original.ActorId, 2, "actors", RoutingId.From("node-a"));
        var candidateB = new ActorRef(original.ActorId, 3, "actors", RoutingId.From("node-b"));
        using var start = new ManualResetEventSlim();

        var replacementA = Task.Run(async () =>
        {
            start.Wait();
            return await BindWithDescriptorFixtureAsync(
                context,
                candidateA,
                CancellationToken.None
            );
        });
        var replacementB = Task.Run(async () =>
        {
            start.Wait();
            return await BindWithDescriptorFixtureAsync(
                context,
                candidateB,
                CancellationToken.None
            );
        });
        start.Set();
        await Task.WhenAll(replacementA, replacementB);

        var terminal = Assert.Single(context.Actors.Bound);
        Assert.Contains(terminal.Ref, new[] { candidateA, candidateB });
        Assert.True(runtime.TryGetSessionActorBinding(original.ActorId, context, out var exact));
        Assert.Equal(terminal.Ref.ObjectGeneration, exact.ObjectGeneration);
        Assert.Equal(terminal.Ref.MeshName, exact.MeshName);
    }

    [Fact]
    public void Failed_bind_terminal_submission_keeps_the_previous_binding_current()
    {
        var state = new ZLinkActorRuntimeState("actor-terminal-rejected");
        _ = BindActorSession(state, "old-token", "old-session", 1);
        Assert.Throws<IOException>(() =>
            ReplaceActorSessionBinding(
                state,
                "new-token",
                "new-session",
                2,
                () => throw new IOException("Terminal submission failed."),
                bindingGeneration: 2
            )
        );
        Assert.True(state.TryGetBoundSession(out var current));
        Assert.Equal("old-token", current.BindingToken);
        Assert.Equal(0, state.SessionBindingTombstoneCount);
        Assert.True(
            ReplaceActorSessionBinding(
                state,
                "new-token",
                "new-session",
                2,
                bindingGeneration: 2
            ).Changed
        );
    }

    [Fact]
    public void Cross_Owner_Rebind_Completes_After_New_Binding_Is_Published()
    {
        var state = new ZLinkActorRuntimeState("actor-order");
        _ = BindActorSession(state, "old-token", "old-session", 1);
        var replacement = ReplaceActorSessionBinding(
            state,
            "new-token",
            "new-session",
            2,
            bindingGeneration: 2
        );
        var cleanupAck = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        Assert.True(replacement.Changed);
        Assert.False(cleanupAck.Task.IsCompleted);
        Assert.True(state.TryGetBoundSession(out var current));
        Assert.Equal("new-token", current.BindingToken);
        Assert.Equal(RoutingId.From("new-session").ToHex(), current.SessionRid.ToHex());
    }

    [Fact]
    public void Rebind_Does_Not_Roll_Back_When_Retired_Session_Cleanup_Is_Unavailable()
    {
        var state = new ZLinkActorRuntimeState("actor-cleanup-gap");
        _ = BindActorSession(state, "old-token", "old-session", 1);
        var replacement = ReplaceActorSessionBinding(
            state,
            "new-token",
            "new-session",
            2,
            bindingGeneration: 2
        );

        Assert.True(replacement.Changed);
        Assert.True(state.TryGetBoundSession(out var current));
        Assert.Equal("new-token", current.BindingToken);
        var stale = Assert.Throws<ZLinkFrameworkException>(() =>
            ReplaceActorSessionBinding(state, "old-token", "old-session", 1)
        );
        Assert.Equal(ZLinkRetryAdvice.DoNotRetry, stale.RetryAdvice);
    }

    [Fact]
    public void Same_Session_Rebind_Is_Idempotent_Without_A_Replacement_Notification()
    {
        var state = new ZLinkActorRuntimeState("actor-same-session");
        _ = BindActorSession(state, "same-token", "same-session", 1);
        var same = ReplaceActorSessionBinding(state, "same-token", "same-session", 1);
        Assert.False(same.Changed);
        Assert.Null(same.Previous);
        var first = ReplaceActorSessionBinding(
            state,
            "next-token",
            "next-session",
            2,
            bindingGeneration: 2
        );

        Assert.True(first.Changed);
        var replay = ReplaceActorSessionBinding(
            state,
            "next-token",
            "next-session",
            2,
            bindingGeneration: 2
        );
        Assert.False(replay.Changed);
        Assert.Null(replay.Previous);
    }

    [Fact]
    public async Task Stale_Exact_Tombstone_Does_Not_Remove_Current_Binding()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-stale-tombstone");
        var actor = new ActorRef(
            "actor-stale-tombstone",
            1,
            "actors",
            RoutingId.From("actor-node")
        );
        var current = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);

        runtime.UnbindSessionActor(actor.ActorId, context, "stale-token");

        Assert.Same(current, Assert.Single(context.Actors.Bound));
    }

    [Fact]
    public async Task Completed_Route_Commit_Is_Exactly_Fenced_And_Idempotent()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-route-commit");
        var source = new ActorRef("actor-route", 7, "actors", RoutingId.From("actor-node-a"));
        var target = new ActorRef("actor-route", 7, "actors", RoutingId.From("actor-node-b"));
        var bound = await BindWithDescriptorFixtureAsync(context, source, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(source.ActorId, context, out var identity));
        const string handoffId = "handoff-route-commit";
        Assert.True(
            (
                await runtime.SealSessionActorRouteAsync(
                    new ZLinkSessionRouteSeal(
                        source.ActorId,
                        identity.BindingToken,
                        identity.BindingGeneration,
                        source.ObjectGeneration,
                        identity.AuthorityOwnerGeneration,
                        identity.MeshName,
                        identity.TargetNodeGeneration,
                        identity.OwnerLeaseGeneration,
                        identity.SessionOwnerNodeGeneration,
                        handoffId
                    ),
                    CancellationToken.None
                )
            ).Acknowledged
        );
        var sealedHighWater = identity.AcceptedHighWater;
        Assert.False(
            runtime.TryAcceptSessionActorFrame(
                source.ActorId,
                identity.BindingToken,
                out var rejectedHighWater
            )
        );
        Assert.Equal(sealedHighWater, rejectedHighWater);

        var stale = runtime.CommitSessionActorRoute(
            new ZLinkSessionRouteCommit(
                source.ActorId,
                identity.BindingToken,
                identity.BindingGeneration,
                source.ObjectGeneration,
                identity.AuthorityOwnerGeneration + 1,
                identity.AuthorityOwnerGeneration + 2,
                identity.MeshName,
                identity.MeshName,
                identity.TargetNodeGeneration,
                identity.TargetNodeGeneration + 1,
                identity.OwnerLeaseGeneration,
                identity.OwnerLeaseGeneration + 1,
                identity.SessionOwnerNodeGeneration,
                identity.AcceptedHighWater,
                handoffId,
                target
            )
        );

        Assert.False(stale.Acknowledged);
        Assert.Equal(source, bound.Ref);

        var command = new ZLinkSessionRouteCommit(
            source.ActorId,
            identity.BindingToken,
            identity.BindingGeneration,
            source.ObjectGeneration,
            identity.AuthorityOwnerGeneration,
            identity.AuthorityOwnerGeneration + 1,
            identity.MeshName,
            identity.MeshName,
            identity.TargetNodeGeneration,
            identity.TargetNodeGeneration + 1,
            identity.OwnerLeaseGeneration,
            identity.OwnerLeaseGeneration + 1,
            identity.SessionOwnerNodeGeneration,
            sealedHighWater,
            handoffId,
            target
        );
        var committed = runtime.CommitSessionActorRoute(command);
        var retried = runtime.CommitSessionActorRoute(command);

        Assert.True(committed.Acknowledged);
        Assert.True(retried.Acknowledged);
        Assert.Equal(target, bound.Ref);
        Assert.Equal(source.ObjectGeneration, bound.Ref.ObjectGeneration);
        Assert.False(
            runtime.TryAcceptSessionActorFrame(
                source.ActorId,
                identity.BindingToken,
                out var committedHighWater
            )
        );
        Assert.Equal(sealedHighWater, committedHighWater);
        var retriedAfterCommit = runtime.CommitSessionActorRoute(command);
        Assert.True(retriedAfterCommit.Acknowledged);
        Assert.Equal(sealedHighWater, retriedAfterCommit.AcceptedHighWater);
        Assert.True(runtime.UnsealCommittedSessionActorRoute(command));
        Assert.True(runtime.UnsealCommittedSessionActorRoute(command));
        Assert.True(
            runtime.TryAcceptSessionActorFrame(
                source.ActorId,
                identity.BindingToken,
                out var nextHighWater
            )
        );
        Assert.Equal(committedHighWater + 1, nextHighWater);
        runtime.CompleteAcceptedSessionActorFrame(source.ActorId, identity.BindingToken);
    }

    [Fact]
    public async Task Push_Admission_Uses_Only_The_Session_Binding_Identity()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-push-binding-identity"));
        var context = CreateSessionContext(runtime, stream);
        var source = new ActorRef(
            "actor-push-binding-identity",
            7,
            "actors",
            RoutingId.From("actor-node-a")
        );
        _ = await BindWithDescriptorFixtureAsync(context, source, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(source.ActorId, context, out var identity));

        // The MeshNode has authenticated the sender. The Session owner uses the
        // Actor identity and binding generation to select its current Session.
        var send = new Pb.BoundSessionSend
        {
            Actor = ZLinkServiceWireCodec.ToWireActorRouteFence(
                source.ActorId,
                source.ObjectGeneration,
                RoutingId.From("actor-node-b"),
                identity.TargetNodeGeneration + 5,
                identity.AuthorityOwnerGeneration + 3,
                identity.OwnerLeaseGeneration + 2
            ),
            ExpectedBindingGeneration = identity.BindingGeneration,
        };
        await runtime.AdmitBoundSessionSendAsync(
            RoutingId.From(send.Actor.TargetNodeRid.Span),
            send,
            ActorFrame([1, 2, 3])
        );
        Assert.Equal(new byte[] { 1, 2, 3 }, Assert.Single(stream.Writes).Payload);

        var wrongBinding = send.Clone();
        wrongBinding.ExpectedBindingGeneration++;
        await runtime.AdmitBoundSessionSendAsync(
            RoutingId.From(wrongBinding.Actor.TargetNodeRid.Span),
            wrongBinding,
            ActorFrame([4, 5, 6])
        );
        var wrongActor = send.Clone();
        wrongActor.Actor.ActorObjectGeneration++;
        await runtime.AdmitBoundSessionSendAsync(
            RoutingId.From(wrongActor.Actor.TargetNodeRid.Span),
            wrongActor,
            ActorFrame([7, 8, 9])
        );
        Assert.Single(stream.Writes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Canonical_Seal_Routes_Command_44_Without_Store_Reread(
        bool pushBeforeRoute,
        bool foreignMetadata
    )
    {
        var loggerFactory = new SessionRouteLoggerFactory();
        var locationStore = new BlockingReadLocationStore(new ZLinkInMemoryProviderLocationStore());
        var runtime = CreateRuntime(loggerFactory: loggerFactory, locationStore: locationStore);
        var store = runtime.Registration.Locations.ResolveStore()!;
        var targetNode = RoutingId.From("actor-node-canonical-target");
        const ulong targetNodeGeneration = 2;
        var targetOwner = await store.ClaimLiveOwnerAsync(
            "target-owner-canonical-push",
            TimeSpan.FromMinutes(5)
        );
        var previousTarget = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(
                store,
                new ZLinkResolvedActorLocation(
                    "actors",
                    "actor-route-canonical",
                    "player",
                    new ActorRef("actor-route-canonical", 1, "actors", targetNode),
                    targetNode,
                    targetNodeGeneration,
                    "entry:canonical-target",
                    1,
                    ZLinkSpotKind.Entry,
                    0,
                    targetOwner.OwnerId,
                    targetOwner.LeaseGeneration,
                    default,
                    0
                )
            )
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                ZLinkAuthorityKeyCodec.EncodeActor("actor-route-canonical"),
                previousTarget.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        var targetAuthoritySnapshot = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishActorAsync(
                store,
                new ZLinkResolvedActorLocation(
                    "actors",
                    "actor-route-canonical",
                    "player",
                    new ActorRef("actor-route-canonical", 1, "actors", targetNode),
                    targetNode,
                    targetNodeGeneration,
                    "entry:canonical-target",
                    1,
                    ZLinkSpotKind.Entry,
                    0,
                    targetOwner.OwnerId,
                    targetOwner.LeaseGeneration,
                    default,
                    0
                )
            )
        );
        var stream = new TestStream(RoutingId.From("session-route-canonical"));
        var context = CreateSessionContext(runtime, stream);
        var source = new ActorRef(
            "actor-route-canonical",
            targetAuthoritySnapshot.ObjectGeneration,
            "actors",
            RoutingId.From("actor-node-canonical-source")
        );
        _ = await BindWithDescriptorFixtureAsync(context, source, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(source.ActorId, context, out var identity));

        var relocationId = new ZLinkServiceWireCodec.RelocationWireId(101, 103);
        var seal = new ZLinkServiceWireCodec.SessionRelocationSealRecord(
            relocationId,
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "source-owner",
                identity.OwnerLeaseGeneration,
                source.NodeRid,
                identity.TargetNodeGeneration,
                "store-canonical-push"
            ),
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                new ZLinkServiceWireCodec.SessionActorIdentityRecord(
                    source.ActorId,
                    source.ObjectGeneration
                ),
                source.NodeRid,
                identity.TargetNodeGeneration,
                identity.AuthorityOwnerGeneration,
                identity.OwnerLeaseGeneration
            ),
            new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                identity.SessionOwnerNodeRid,
                identity.SessionOwnerNodeGeneration,
                identity.SessionOwnerId,
                identity.SessionOwnerLeaseGeneration,
                identity.Context.RoutingId!.Value,
                identity.BindingGeneration
            ),
            RoutingId.From("target"),
            3
        );
        if (foreignMetadata)
            seal = seal with
            {
                Actor = seal.Actor with
                {
                    AuthorityOwnerGeneration = identity.AuthorityOwnerGeneration + 100,
                },
            };
        _ = await runtime.SealCanonicalSessionActorRouteAsync(
            identity.MeshName,
            seal,
            CancellationToken.None
        );

        var targetAuthority = targetAuthoritySnapshot.AuthorityOwnerGeneration;
        var targetOwnerLease = checked((ulong)targetOwner.LeaseGeneration);
        Assert.True(targetAuthority > identity.AuthorityOwnerGeneration);
        var send = new Pb.BoundSessionSend
        {
            Actor = ZLinkServiceWireCodec.ToWireActorRouteFence(
                source.ActorId,
                source.ObjectGeneration,
                targetNode,
                targetNodeGeneration,
                targetAuthority,
                targetOwnerLease
            ),
            ExpectedBindingGeneration = identity.BindingGeneration,
        };
        var frame = ActorFrame([7, 8, 9]);

        if (pushBeforeRoute)
            await runtime.AdmitBoundSessionSendAsync(
                RoutingId.From(send.Actor.TargetNodeRid.Span),
                send,
                frame
            );
        // Actor-to-Session push uses the current binding during a seal.
        Assert.Equal(pushBeforeRoute ? 1 : 0, stream.Writes.Count);

        var command44 = new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            relocationId,
            foreignMetadata
                ? seal.Coordinator with
                {
                    OwnerId = "different-coordinator",
                }
                : seal.Coordinator,
            ZLinkRelocationRole.Target,
            seal.Actor.Actor,
            seal.Session,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                identity.AuthorityOwnerGeneration,
                targetAuthority,
                targetNode,
                targetNodeGeneration,
                identity.OwnerLeaseGeneration
            )
        );
        locationStore.BlockReads();
        try
        {
            await runtime
                .RouteCanonicalSessionActorAsync(
                    command44,
                    new ZLinkSessionRelocationAuthenticatedRoute(
                        targetNode,
                        targetNodeGeneration,
                        identity.MeshName,
                        targetAuthority,
                        OwnerLeaseGeneration: 0
                    ),
                    CancellationToken.None
                )
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(1));
            Assert.Equal(0, locationStore.BlockedReadCount);
            Assert.Equal(pushBeforeRoute ? 1 : 0, stream.Writes.Count);
        }
        finally
        {
            locationStore.ReleaseReads();
        }

        if (!pushBeforeRoute)
            await runtime.AdmitBoundSessionSendAsync(
                RoutingId.From(send.Actor.TargetNodeRid.Span),
                send,
                frame
            );
        Assert.Single(stream.Writes);
        Assert.Equal(new byte[] { 7, 8, 9 }, stream.Writes[0].Payload);

        Assert.True(
            runtime.RouteCanonicalSessionActor(
                command44 with
                {
                    Coordinator = command44.Coordinator with { OwnerId = "duplicate-coordinator" },
                    Route = command44.Route with
                    {
                        TargetAuthorityOwnerGeneration = targetAuthority + 1,
                    },
                },
                new ZLinkSessionRelocationAuthenticatedRoute(
                    targetNode,
                    targetNodeGeneration,
                    identity.MeshName,
                    targetAuthority,
                    OwnerLeaseGeneration: 0
                )
            )
        );
        await runtime.RouteCanonicalSessionActorAsync(
            command44 with
            {
                RelocationId = new ZLinkServiceWireCodec.RelocationWireId(107, 109),
            },
            new ZLinkSessionRelocationAuthenticatedRoute(
                targetNode,
                targetNodeGeneration,
                identity.MeshName,
                targetAuthority,
                targetOwnerLease
            ),
            CancellationToken.None
        );

        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Equal(
            2,
            loggerFactory.Entries.Count(entry =>
                entry.Level == LogLevel.Warning
                && entry.Message.StartsWith("late_session_route_update ", StringComparison.Ordinal)
            )
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Second_seal_loss_resolves_by_abort_or_physical_close(bool abortFirst)
    {
        var time = new SealTimeProvider();
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            TimeSpan.FromMilliseconds(17),
            time
        );
        var runtime = CreateRuntime();
        var closeCount = 0;
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stream = new TestStream(RoutingId.From("session-seal-timeout"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            () =>
            {
                Interlocked.Increment(ref closeCount);
                closed.TrySetResult();
                return ValueTask.CompletedTask;
            },
            static _ => ValueTask.CompletedTask
        );
        var route = SessionBindingRoute("actor-seal-timeout", 3);
        var sessionRid = context.RoutingId!.Value;
        var sessionOwnerRid = RoutingId.From("session-owner-timeout");
        var actor = new ZLinkSessionActor(
            context,
            route.Ref.ActorId,
            sessionRid,
            "binding-seal-timeout"
        );
        _ = await table.BindAsync(
            ZLinkActorId.FromBoundary(route.Ref.ActorId, nameof(route)),
            context,
            actor.BindingToken,
            actor,
            bindingGeneration: 5,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerNodeRid: sessionOwnerRid,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );

        var siblingRoute = SessionBindingRoute("actor-seal-timeout-sibling", 3);
        var sibling = new ZLinkSessionActor(
            context,
            siblingRoute.Ref.ActorId,
            sessionRid,
            "binding-seal-timeout-sibling"
        );
        _ = await table.BindAsync(
            ZLinkActorId.FromBoundary(siblingRoute.Ref.ActorId, nameof(siblingRoute)),
            context,
            sibling.BindingToken,
            sibling,
            bindingGeneration: 6,
            siblingRoute,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerNodeRid: sessionOwnerRid,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );

        var replacementContext = CreateSessionContext(runtime, "replacement-seal-sibling");
        var replacementSibling = new ZLinkSessionActor(
            replacementContext,
            siblingRoute.Ref.ActorId,
            replacementContext.RoutingId!.Value,
            "replacement-seal-sibling-token"
        );
        _ = await table.BindAsync(
            ZLinkActorId.FromBoundary(siblingRoute.Ref.ActorId, nameof(siblingRoute)),
            replacementContext,
            replacementSibling.BindingToken,
            replacementSibling,
            bindingGeneration: 7,
            siblingRoute,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerNodeRid: sessionOwnerRid,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );

        var targetTenure = new ZLinkSessionOutboundTenure(
            route.Ref.ActorId,
            route.Ref.ObjectGeneration,
            BindingGeneration: 5,
            SessionOwnerNodeGeneration: 7,
            sessionRid
        );
        var admission = await table.AdmitOutboundAsync(targetTenure, ActorFrame([1, 2, 3]));
        Assert.Equal(ZLinkSessionOutboundAdmissionKind.Immediate, admission.Kind);
        Assert.Equal(ZLinkSessionOutboundDelivery.Delivered, admission.Delivery);
        Assert.Equal(new byte[] { 1, 2, 3 }, stream.Writes.Single().Payload);
        var staleBinding = await table.AdmitOutboundAsync(
            targetTenure with
            {
                BindingGeneration = 6,
            },
            ActorFrame([4, 5, 6])
        );
        Assert.Equal(ZLinkSessionOutboundAdmissionKind.WrongSession, staleBinding.Kind);

        var seal = new ZLinkServiceWireCodec.SessionRelocationSealRecord(
            new ZLinkServiceWireCodec.RelocationWireId(101, 109),
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "source-owner",
                route.OwnerLeaseGeneration,
                route.Ref.NodeRid,
                route.TargetNodeGeneration,
                "store-timeout"
            ),
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                new ZLinkServiceWireCodec.SessionActorIdentityRecord(
                    route.Ref.ActorId,
                    route.Ref.ObjectGeneration
                ),
                RoutingId.From("lagging-actor-route-copy"),
                route.TargetNodeGeneration + 1,
                route.AuthorityOwnerGeneration + 1,
                route.OwnerLeaseGeneration + 1
            ),
            new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                sessionOwnerRid,
                7,
                "session-owner",
                11,
                sessionRid,
                5
            ),
            RoutingId.From("target"),
            3
        );
        if (abortFirst)
            Assert.True((await table.AcceptAsync(route.Ref.ActorId, actor.BindingToken)).Accepted);
        var installed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sealing = table
            .SealCanonicalRouteAsync(seal, CancellationToken.None, () => installed.SetResult())
            .AsTask();
        await installed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (!abortFirst)
            await sealing;
        var routeWait = table
            .WaitForRouteAvailableAsync(
                route.Ref.ActorId,
                actor.BindingToken,
                CancellationToken.None
            )
            .AsTask();

        var late = new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            seal.RelocationId,
            seal.Coordinator,
            ZLinkRelocationRole.Source,
            seal.Actor.Actor,
            seal.Session,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(
                route.AuthorityOwnerGeneration
            )
        );
        async ValueTask<bool> AbortAsync() =>
            await table.RouteCanonicalAsync(
                late,
                new ZLinkSessionRelocationAuthenticatedRoute(
                    route.Ref.NodeRid,
                    route.TargetNodeGeneration,
                    route.MeshName.Value,
                    route.AuthorityOwnerGeneration,
                    route.OwnerLeaseGeneration
                )
            );

        Assert.Single(stream.Writes);
        if (abortFirst)
        {
            Assert.False(sealing.IsCompleted);
            await Assert.ThrowsAsync<InvalidDataException>(() => AbortAsync().AsTask());
            Assert.False(routeWait.IsCompleted);
            await table.CompleteAcceptedAsync(route.Ref.ActorId, actor.BindingToken);
            await sealing;
            Assert.True(await AbortAsync());
            Assert.True(await routeWait);
            var next = await table.AdmitOutboundAsync(targetTenure, ActorFrame([7, 8, 9]));
            Assert.Equal(ZLinkSessionOutboundDelivery.Delivered, next.Delivery);
            Assert.Equal(new byte[] { 1, 2, 3 }, stream.Writes.First().Payload);
            Assert.Equal(new byte[] { 7, 8, 9 }, stream.Writes.Last().Payload);
            Assert.Equal(2, stream.Writes.Count);
            Assert.Equal(0, closeCount);
            return;
        }

        Assert.False(routeWait.IsCompleted);
        time.Advance(TimeSpan.FromMilliseconds(16));
        await Task.Yield();
        Assert.Equal(0, Volatile.Read(ref closeCount));
        Assert.False(routeWait.IsCompleted);
        Assert.NotNull(await table.GetBindingAsync(route.Ref.ActorId, actor.BindingToken));

        time.Advance(TimeSpan.FromMilliseconds(1));
        await closed.Task.WaitAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(1, Volatile.Read(ref closeCount));
        Assert.True(await routeWait.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.False(await AbortAsync());
        var lost = await table.AdmitOutboundAsync(targetTenure, ActorFrame([7, 8, 9]));
        Assert.Equal(ZLinkSessionOutboundAdmissionKind.NoBinding, lost.Kind);
        var lostPush = await table.AdmitBoundSessionPushAsync(
            new ZLinkSessionPushIdentity(route.Ref.ActorId, route.Ref.ObjectGeneration, 5),
            ActorFrame([7, 8, 9]),
            unreliableChannel: null
        );
        Assert.Equal(ZLinkSessionOutboundAdmissionKind.NoBinding, lostPush.Kind);
        foreach (var binding in new[] { actor, sibling })
        {
            Assert.False((await table.AcceptAsync(binding.ActorId, binding.BindingToken)).Accepted);
            var oneWay = await table.AcceptOneWayAsync(
                binding.ActorId,
                binding.BindingToken,
                sequence => new ZLinkHeldSessionRelay(
                    sequence,
                    static _ => ValueTask.CompletedTask,
                    static _ => { },
                    static _ => { }
                )
            );
            Assert.False(oneWay.Accepted);
        }
        var lateRoute = SessionBindingRoute("actor-after-timeout", 3);
        var lateActor = new ZLinkSessionActor(context, lateRoute.Ref.ActorId, sessionRid, "late");
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await table.BindAsync(
                ZLinkActorId.FromBoundary(lateRoute.Ref.ActorId, nameof(lateRoute)),
                context,
                lateActor.BindingToken,
                lateActor,
                bindingGeneration: 8,
                lateRoute,
                sessionOwnerNodeGeneration: 7,
                sessionOwnerNodeRid: sessionOwnerRid,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 11
            )
        );
        var closingEntry = await table.GetEntryForSessionAsync(route.Ref.ActorId, context);
        Assert.NotNull(closingEntry);
        var lostReply = await table.DeliverReplyAsync(
            route.Ref.ActorId,
            closingEntry,
            ActorFrame([7, 8, 9])
        );
        Assert.Equal(ZLinkSessionOutboundAdmissionKind.NoBinding, lostReply.Kind);
        Assert.Null(await table.ReserveReplyAsync(route.Ref.ActorId, closingEntry));
        Assert.Single(stream.Writes);

        // This fixture owns the physical close callback. Drain the same snapshot as CleanupAsync.
        var snapshot = await table.SnapshotActorsAsync(context);
        Assert.Equal(2, snapshot.Count);
        Assert.Contains(actor, snapshot);
        Assert.Contains(sibling, snapshot);
        foreach (ZLinkSessionActor bound in snapshot)
            await table.UnbindAsync(bound.ActorId, context, bound.BindingToken);
        Assert.Null(await table.GetBindingAsync(route.Ref.ActorId, actor.BindingToken));
        Assert.Null(await table.GetBindingAsync(siblingRoute.Ref.ActorId, sibling.BindingToken));
        Assert.NotNull(
            await table.GetBindingAsync(siblingRoute.Ref.ActorId, replacementSibling.BindingToken)
        );
        Assert.Null(
            await table.GetExactRetiredBindingAsync(
                siblingRoute.Ref.ActorId,
                sessionOwnerRid,
                sessionRid,
                7,
                "session-owner",
                11,
                6
            )
        );

        time.Advance(TimeSpan.FromMilliseconds(17));
        await Task.Yield();
        Assert.Equal(1, Volatile.Read(ref closeCount));
    }

    [Fact]
    public async Task Ingress_Seal_Waits_For_The_Accepted_Frame_To_Terminate()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-seal-drain");
        var actor = new ActorRef("actor-seal-drain", 7, "actors", RoutingId.From("actor-node-a"));
        _ = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var identity));
        Assert.True(
            runtime.TryAcceptSessionActorFrame(
                actor.ActorId,
                identity.BindingToken,
                out var acceptedHighWater
            )
        );

        var seal = runtime
            .SealSessionActorRouteAsync(
                new ZLinkSessionRouteSeal(
                    actor.ActorId,
                    identity.BindingToken,
                    identity.BindingGeneration,
                    actor.ObjectGeneration,
                    identity.AuthorityOwnerGeneration,
                    identity.MeshName,
                    identity.TargetNodeGeneration,
                    identity.OwnerLeaseGeneration,
                    identity.SessionOwnerNodeGeneration,
                    "handoff-drain"
                ),
                CancellationToken.None
            )
            .AsTask();

        Assert.False(seal.IsCompleted);
        runtime.CompleteAcceptedSessionActorFrame(actor.ActorId, identity.BindingToken);
        var result = await seal;

        Assert.True(result.Acknowledged);
        Assert.Equal(acceptedHighWater, result.AcceptedHighWater);
        Assert.False(
            runtime.TryAcceptSessionActorFrame(
                actor.ActorId,
                identity.BindingToken,
                out var postSealHighWater
            )
        );
        Assert.Equal(acceptedHighWater, postSealHighWater);
    }

    [Fact]
    public async Task Sealed_Route_Holds_Frame_Admission_Until_Unseal()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-seal-unavailable");
        var actor = new ActorRef(
            "actor-seal-unavailable",
            7,
            "actors",
            RoutingId.From("actor-node-a")
        );
        var bound = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, context, out var identity));
        Assert.True(
            (
                await runtime.SealSessionActorRouteAsync(
                    new ZLinkSessionRouteSeal(
                        actor.ActorId,
                        identity.BindingToken,
                        identity.BindingGeneration,
                        actor.ObjectGeneration,
                        identity.AuthorityOwnerGeneration,
                        identity.MeshName,
                        identity.TargetNodeGeneration,
                        identity.OwnerLeaseGeneration,
                        identity.SessionOwnerNodeGeneration,
                        "handoff-seal-unavailable"
                    ),
                    CancellationToken.None
                )
            ).Acknowledged
        );

        var wait = runtime
            .WaitForSessionActorRouteAvailableAsync(
                actor.ActorId,
                identity.BindingToken,
                CancellationToken.None
            )
            .AsTask();
        Assert.False(wait.IsCompleted);

        var target = new ActorRef(
            actor.ActorId,
            actor.ObjectGeneration,
            actor.MeshName,
            RoutingId.From("actor-node-b")
        );
        var command = new ZLinkSessionRouteCommit(
            actor.ActorId,
            identity.BindingToken,
            identity.BindingGeneration,
            actor.ObjectGeneration,
            identity.AuthorityOwnerGeneration,
            identity.AuthorityOwnerGeneration + 1,
            identity.MeshName,
            identity.MeshName,
            identity.TargetNodeGeneration,
            identity.TargetNodeGeneration + 1,
            identity.OwnerLeaseGeneration,
            identity.OwnerLeaseGeneration + 1,
            identity.SessionOwnerNodeGeneration,
            identity.AcceptedHighWater,
            "handoff-seal-unavailable",
            target
        );
        Assert.True(runtime.CommitSessionActorRoute(command).Acknowledged);
        Assert.True(runtime.UnsealCommittedSessionActorRoute(command));
        Assert.True(await wait);

        Assert.True(
            runtime.TryAcceptSessionActorFrame(
                actor.ActorId,
                identity.BindingToken,
                out var acceptedHighWater
            )
        );
        Assert.Equal(identity.AcceptedHighWater + 1, acceptedHighWater);
        runtime.CompleteAcceptedSessionActorFrame(actor.ActorId, identity.BindingToken);
    }

    [Fact]
    public async Task Completed_Route_Commit_Rejects_Each_Stale_Binding_Fence()
    {
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-route-fences");
        var source = new ActorRef(
            "actor-route-fences",
            7,
            "actors",
            RoutingId.From("actor-node-a")
        );
        var target = new ActorRef(
            source.ActorId,
            source.ObjectGeneration,
            "actors",
            RoutingId.From("actor-node-b")
        );
        var bound = await BindWithDescriptorFixtureAsync(context, source, CancellationToken.None);
        Assert.True(runtime.TryGetSessionActorBinding(source.ActorId, context, out var identity));
        const string handoffId = "handoff-route-fences";
        Assert.True(
            (
                await runtime.SealSessionActorRouteAsync(
                    new ZLinkSessionRouteSeal(
                        source.ActorId,
                        identity.BindingToken,
                        identity.BindingGeneration,
                        source.ObjectGeneration,
                        identity.AuthorityOwnerGeneration,
                        identity.MeshName,
                        identity.TargetNodeGeneration,
                        identity.OwnerLeaseGeneration,
                        identity.SessionOwnerNodeGeneration,
                        handoffId
                    ),
                    CancellationToken.None
                )
            ).Acknowledged
        );

        var current = new ZLinkSessionRouteCommit(
            source.ActorId,
            identity.BindingToken,
            identity.BindingGeneration,
            source.ObjectGeneration,
            identity.AuthorityOwnerGeneration,
            identity.AuthorityOwnerGeneration + 1,
            identity.MeshName,
            identity.MeshName,
            identity.TargetNodeGeneration,
            identity.TargetNodeGeneration + 1,
            identity.OwnerLeaseGeneration,
            identity.OwnerLeaseGeneration + 1,
            identity.SessionOwnerNodeGeneration,
            identity.AcceptedHighWater,
            handoffId,
            target
        );
        var staleCommands = new[]
        {
            current with
            {
                BindingToken = "stale-binding",
            },
            current with
            {
                BindingGeneration = current.BindingGeneration + 1,
            },
            current with
            {
                ObjectGeneration = current.ObjectGeneration + 1,
            },
            current with
            {
                PreviousAuthorityOwnerGeneration = current.PreviousAuthorityOwnerGeneration + 1,
            },
            current with
            {
                PreviousMeshName = "stale-mesh",
            },
            current with
            {
                PreviousTargetNodeGeneration = current.PreviousTargetNodeGeneration + 1,
            },
            current with
            {
                PreviousOwnerLeaseGeneration = current.PreviousOwnerLeaseGeneration + 1,
            },
            current with
            {
                SessionOwnerNodeGeneration = current.SessionOwnerNodeGeneration + 1,
            },
            current with
            {
                AcceptedHighWater = current.AcceptedHighWater + 1,
            },
            current with
            {
                TargetActor = new ActorRef(
                    target.ActorId,
                    target.ObjectGeneration + 1,
                    target.MeshName,
                    target.NodeRid
                ),
            },
        };

        foreach (var stale in staleCommands)
        {
            Assert.False(runtime.CommitSessionActorRoute(stale).Acknowledged);
            Assert.Equal(source, bound.Ref);
        }
    }

    [Fact]
    public async Task Bound_Actor_Relay_Does_Not_Resolve_The_Location_Store_Per_Message()
    {
        var directory = new MissingActorDirectory();
        var runtime = CreateRuntime(actorDirectory: directory);
        var context = CreateSessionContext(runtime, "session-rid");
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        var bound = await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);
        using var payload = Message.From(new byte[] { 1, 2, 3 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "ActorPingReq",
            ZlinkStreamMetadata.Empty
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                header,
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        Assert.Equal(0, directory.Calls);
        Assert.Equal(actor, Assert.Single(context.Actors.Bound).Ref);
    }

    [Fact]
    public async Task Bound_Actor_Relay_Keeps_The_Exact_Bound_Route_Until_Relocation_Switches_It()
    {
        var current = new ActorRef("actor-1", 2, "actors", RoutingId.From("actor-node-b"));
        var directory = new FixedActorDirectory(current);
        var runtime = CreateRuntime(actorDirectory: directory);
        var context = CreateSessionContext(runtime, "session-rid");
        var stale = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node-a"));
        var bound = await BindWithDescriptorFixtureAsync(context, stale, CancellationToken.None);
        using var payload = Message.From(new byte[] { 1, 2, 3 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.None,
            null,
            "ActorPingReq",
            ZlinkStreamMetadata.Empty
        );

        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await context.ActorCoordinator.RelayToActorAsync(
                bound,
                header,
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            )
        );

        var retained = Assert.Single(context.Actors.Bound);
        Assert.Same(bound, retained);
        Assert.Equal(stale, retained.Ref);
        Assert.Equal(0, directory.Calls);
    }

    [Fact]
    public async Task Session_Owner_Tombstone_Rejects_Every_Late_Commit_Until_Expiry()
    {
        var time = new ManualTimeProvider();
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(1),
            new ZLinkLocationOptions().SessionRelocationSealTimeout,
            time,
            maxTombstones: 2
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-tombstone");
        var sessionRid = context.RoutingId!.Value;
        var route = SessionBindingRoute("actor-tombstone", targetNodeGeneration: 3);
        var actor = new ZLinkSessionActor(
            context,
            route.Ref.ActorId,
            sessionRid,
            "binding-tombstone"
        );
        var actorKey = ZLinkActorId.FromBoundary(route.Ref.ActorId, nameof(route));
        _ = await table.BindAsync(
            actorKey,
            context,
            actor.BindingToken,
            actor,
            bindingGeneration: 5,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );

        await table.TombstoneAsync(
            route.Ref.ActorId,
            sessionRid,
            actor.BindingToken,
            bindingGeneration: 5,
            sessionOwnerNodeGeneration: 7,
            route
        );

        Assert.Equal(1, await table.GetTombstoneCountAsync());
        await AssertLateCommitRejectedAsync();
        await AssertLateCommitRejectedAsync();
        Assert.Equal(1, await table.GetTombstoneCountAsync());

        time.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal(0, await table.GetTombstoneCountAsync());
        _ = await table.BindAsync(
            actorKey,
            context,
            actor.BindingToken,
            actor,
            bindingGeneration: 5,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );
        Assert.NotNull(await table.GetBindingAsync(route.Ref.ActorId, actor.BindingToken));
        return;

        async Task AssertLateCommitRejectedAsync()
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await table.BindAsync(
                    actorKey,
                    context,
                    actor.BindingToken,
                    actor,
                    bindingGeneration: 5,
                    route,
                    sessionOwnerNodeGeneration: 7,
                    sessionOwnerId: "session-owner",
                    sessionOwnerLeaseGeneration: 11
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
            Assert.Equal(ZLinkRetryAdvice.DoNotRetry, error.RetryAdvice);
        }
    }

    [Fact]
    public async Task Session_Owner_Tombstone_Requires_The_Full_Actor_Route_Fence()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-full-fence");
        var sessionRid = context.RoutingId!.Value;
        var route = SessionBindingRoute("actor-full-fence", targetNodeGeneration: 3);
        var actor = new ZLinkSessionActor(
            context,
            route.Ref.ActorId,
            sessionRid,
            "binding-full-fence"
        );
        var actorKey = ZLinkActorId.FromBoundary(route.Ref.ActorId, nameof(route));
        _ = await table.BindAsync(
            actorKey,
            context,
            actor.BindingToken,
            actor,
            bindingGeneration: 5,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );
        var reusedRidFromAnotherLifecycle = SessionBindingRoute(
            route.Ref.ActorId,
            targetNodeGeneration: 4
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await table.TombstoneAsync(
                route.Ref.ActorId,
                sessionRid,
                actor.BindingToken,
                bindingGeneration: 5,
                sessionOwnerNodeGeneration: 7,
                reusedRidFromAnotherLifecycle
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
        var retained = Assert.IsType<ZLinkSessionBindingEntry>(
            await table.GetBindingAsync(route.Ref.ActorId, actor.BindingToken)
        );
        Assert.Equal(route, retained.Route);
        Assert.Equal(0, await table.GetTombstoneCountAsync());
    }

    [Fact]
    public async Task Session_Owner_Tombstone_Capacity_Fails_Closed()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromMinutes(1),
            new ZLinkLocationOptions().SessionRelocationSealTimeout,
            maxTombstones: 2
        );
        var routeA = SessionBindingRoute("actor-capacity-a", 1);
        var routeB = SessionBindingRoute("actor-capacity-b", 1);
        var routeC = SessionBindingRoute("actor-capacity-c", 1);

        await AddTombstoneAsync(routeA, "session-a", "binding-a");
        await AddTombstoneAsync(routeB, "session-b", "binding-b");
        var capacity = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await AddTombstoneAsync(routeC, "session-c", "binding-c")
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, capacity.Kind);
        Assert.Equal(2, await table.GetTombstoneCountAsync());
        return;

        async Task AddTombstoneAsync(ZLinkSessionBindingRoute route, string session, string token)
        {
            await table.TombstoneAsync(
                route.Ref.ActorId,
                RoutingId.From(session),
                token,
                bindingGeneration: 1,
                sessionOwnerNodeGeneration: 1,
                route
            );
        }
    }

    [Fact]
    public async Task Late_Route_Seal_Abort_After_Rebind_Is_A_Fenced_Noop()
    {
        var table = new ZLinkSessionActorBindingTable(
            TimeSpan.FromSeconds(30),
            new ZLinkLocationOptions().SessionRelocationSealTimeout
        );
        var runtime = CreateRuntime();
        var context = CreateSessionContext(runtime, "session-rebind-first");
        var route = SessionBindingRoute("actor-rebind", targetNodeGeneration: 3);
        var firstActor = new ZLinkSessionActor(
            context,
            route.Ref.ActorId,
            context.RoutingId!.Value,
            "binding-first"
        );
        var actorKey = ZLinkActorId.FromBoundary(route.Ref.ActorId, nameof(route));
        _ = await table.BindAsync(
            actorKey,
            context,
            firstActor.BindingToken,
            firstActor,
            bindingGeneration: 5,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );
        var seal = new ZLinkSessionRouteSeal(
            route.Ref.ActorId,
            firstActor.BindingToken,
            BindingGeneration: 5,
            route.Ref.ObjectGeneration,
            route.AuthorityOwnerGeneration,
            route.MeshName.Value,
            route.TargetNodeGeneration,
            route.OwnerLeaseGeneration,
            SessionOwnerNodeGeneration: 7,
            "handoff-abort"
        );
        var sealResult = await table.SealRouteAsync(seal, CancellationToken.None);
        Assert.True(sealResult.Acknowledged);

        // The session reconnects and rebinds before the (no longer awaited)
        // relocation abort reaches the session owner.
        var reboundContext = CreateSessionContext(runtime, "session-rebind-second");
        var reboundActor = new ZLinkSessionActor(
            reboundContext,
            route.Ref.ActorId,
            reboundContext.RoutingId!.Value,
            "binding-second"
        );
        _ = await table.BindAsync(
            actorKey,
            reboundContext,
            reboundActor.BindingToken,
            reboundActor,
            bindingGeneration: 6,
            route,
            sessionOwnerNodeGeneration: 7,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 11
        );

        // The late abort carries the pre-rebind binding identity and must not
        // touch the rebound session.
        Assert.False(await table.AbortRouteSealAsync(seal));
        var acceptance = Assert.IsType<ZLinkSessionFrameAcceptance>(
            await table.AcceptAsync(route.Ref.ActorId, reboundActor.BindingToken)
        );
        Assert.True(acceptance.Accepted);
        Assert.Equal(1UL, acceptance.AcceptedHighWater);
    }

    private static ZLinkSessionBindingRoute SessionBindingRoute(
        string actorId,
        ulong targetNodeGeneration
    )
    {
        const string meshName = "actors";
        return ZLinkSessionBindingRoute.Create(
            new ActorRef(actorId, 11, meshName, RoutingId.From("actor-node")),
            meshName,
            targetNodeGeneration,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 17
        );
    }

    // Session-Actor binding §3·§4: binding needs the Session owner MeshNode descriptor, which a
    // runtime that has not started does not have. These transport-level tests bind through the
    // coordinator's serialization and replacement rules with an Actor owner acknowledgement
    // that carries this descriptor fixture's identity.
    private static readonly RoutingId FixtureSessionOwnerNodeRid = RoutingId.From(
        "fixture-session-owner-node"
    );
    private const ulong FixtureSessionOwnerNodeGeneration = 3;
    private const string FixtureSessionOwnerId = "fixture-session-owner-host";
    private const ulong FixtureSessionOwnerLeaseGeneration = 5;
    private const ulong FixtureActorOwnerGeneration = 1;

    internal static ValueTask<IZLinkSessionActor> BindWithDescriptorFixtureAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        CancellationToken cancellationToken
    ) =>
        context.ActorCoordinator.BindOrGetActorAsync(
            context,
            actor,
            ConfirmWithDescriptorFixture,
            cancellationToken
        );

    private static readonly ZLinkServiceWireCodec.RequestSourceFence FixtureOwner = new(
        FixtureSessionOwnerId,
        FixtureSessionOwnerLeaseGeneration,
        FixtureSessionOwnerNodeRid,
        FixtureSessionOwnerNodeGeneration
    );

    private static ValueTask<ZLinkSessionBindingIdentity> ConfirmWithDescriptorFixture(
        ZLinkSessionContext context,
        ActorRef actor,
        ZLinkSessionActorBindingTable.PendingBinding attempt,
        long started,
        CancellationToken cancellationToken
    ) => ConfirmWithOwnerAsync(context, actor, attempt, FixtureOwner, cancellationToken);

    private static async ValueTask<ZLinkSessionBindingIdentity> ConfirmWithOwnerAsync(
        ZLinkSessionContext context,
        ActorRef actor,
        ZLinkSessionActorBindingTable.PendingBinding attempt,
        ZLinkServiceWireCodec.RequestSourceFence owner,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var runtime = context.Runtime;
        var sessionRid =
            context.RoutingId
            ?? throw new InvalidOperationException(
                "Actor session binding requires a stream routing id."
            );
        var bindingGeneration = attempt.Key.ExpectedBindingGeneration;
        await attempt
            .BeginAsync(owner.NodeRid, owner.NodeGeneration, owner.OwnerId, owner.LeaseGeneration)
            .ConfigureAwait(false);
        var bindingToken = ZLinkActorBoundSessionBindingToken.Canonical(
            owner.NodeRid,
            owner.NodeGeneration,
            owner.OwnerId,
            owner.LeaseGeneration,
            sessionRid,
            bindingGeneration
        );
        runtime.BindActorSession(
            actor.ActorId,
            null,
            sessionRid,
            bindingToken,
            bindingGeneration,
            actor.ObjectGeneration,
            FixtureActorOwnerGeneration,
            actor.MeshName,
            FixtureActorOwnerGeneration,
            FixtureActorOwnerGeneration,
            owner.NodeGeneration,
            0,
            owner.OwnerId,
            owner.LeaseGeneration
        );
        return new(
            bindingToken,
            bindingGeneration,
            ZLinkMeshName.FromBoundary(actor.MeshName, nameof(actor.MeshName)),
            TargetNodeGeneration: FixtureActorOwnerGeneration,
            OwnerLeaseGeneration: FixtureActorOwnerGeneration,
            AuthorityOwnerGeneration: FixtureActorOwnerGeneration,
            SessionOwnerNodeGeneration: owner.NodeGeneration,
            SessionOwnerNodeRid: owner.NodeRid,
            SessionOwnerId: owner.OwnerId,
            SessionOwnerLeaseGeneration: owner.LeaseGeneration
        );
    }

    private static ZLinkSessionContext CreateSessionContext(
        ZLinkFrameworkRuntime runtime,
        string sessionRid
    )
    {
        return CreateSessionContext(runtime, new TestStream(RoutingId.From(sessionRid)));
    }

    private static ZLinkSessionContext CreateSessionContext(
        ZLinkFrameworkRuntime runtime,
        TestStream stream
    )
    {
        return new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
    }

    private static ZLinkActorBoundSession? BindActorSession(
        ZLinkActorRuntimeState state,
        string bindingToken,
        string sessionRid,
        ulong authorityOwnerGeneration
    ) =>
        state.BindSession(
            RoutingId.From("session-owner"),
            RoutingId.From(sessionRid),
            bindingToken,
            bindingGeneration: 1,
            objectGeneration: 1,
            authorityOwnerGeneration: authorityOwnerGeneration,
            meshName: ZLinkMeshName.FromBoundary("actors", "meshName"),
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 1,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );

    private static ZLinkActorSessionBindingTransition ReplaceActorSessionBinding(
        ZLinkActorRuntimeState state,
        string bindingToken,
        string sessionRid,
        ulong authorityOwnerGeneration,
        Action? beforePublish = null,
        ulong bindingGeneration = 1
    ) =>
        state.ReplaceSessionBinding(
            RoutingId.From("session-owner"),
            RoutingId.From(sessionRid),
            bindingToken,
            bindingGeneration: bindingGeneration,
            objectGeneration: 1,
            authorityOwnerGeneration: authorityOwnerGeneration,
            meshName: ZLinkMeshName.FromBoundary("actors", "meshName"),
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 1,
            acceptedHighWater: 0,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1,
            beforePublish: beforePublish
        );

    [Fact]
    public async Task Stored_V1_Binding_Token_Is_Unavailable_For_The_Current_Session()
    {
        // ZLAP v6 with an independently computed SHA-256 of the v1 binding bytes and CRC-32C.
        var stored = Convert.FromHexString(
            "5a4c415006000102030405060708090a0b0c0d0e0f1001011a666978747572652d736573"
                + "73696f6e2d6f776e65722d6e6f64650b73657373696f6e2d726964400039413343324445"
                + "313632323339443732343930433746384237344142313145434435344241413838443432"
                + "363930394635383037424138443233353730383832010000000000000001000000000000"
                + "00010000000000000006006163746f727301000000000000000100000000000000030000"
                + "000000000000000000000000001a00666978747572652d73657373696f6e2d6f776e6572"
                + "2d686f73740500000000000000420000005a4c4155010000000000340001001001410142"
                + "010143000000000000000201014400000000000000030145014600000000000000040000"
                + "00000000000000b23747978cb5da00"
        );
        Assert.True(ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(stored, out var authority));
        var route = authority.BoundSessionRoute;
        var directory = new MissingActorDirectory();
        var runtime = CreateRuntime(actorDirectory: directory);
        var context = CreateSessionContext(runtime, "session-rid");
        var actor = new ActorRef("actor-1", 1, "actors", RoutingId.From("actor-node"));
        var bound = Assert.IsType<ZLinkSessionActor>(
            await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None)
        );
        var restored = new ZLinkSessionActor(
            context,
            actor.ActorId,
            route.SessionRid!.Value,
            route.BindingToken!,
            bound.Slot
        );
        using var payload = Message.From(new byte[] { 1, 2, 3 });
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Request,
            ZlinkStreamCodec.Json,
            ZlinkStreamHeaderFlags.HasRequestSeq,
            new ZlinkStreamRequestSeq(1),
            "ActorPingReq",
            ZlinkStreamMetadata.Empty
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await context.ActorCoordinator.RelayToActorAsync(
                restored,
                header,
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(0, directory.Calls);
        Assert.Same(bound, Assert.Single(context.Actors.Bound));
        Assert.Equal(
            "C76B7F175D3AB4AF09B742D54AFAB24CC06DC6D3526E2CDE4C9B2DB02108230E",
            bound.BindingToken
        );
    }

    [Fact]
    public async Task Conditional_Bound_Session_Send_Reports_SkippedNotBound_For_A_Stale_Token()
    {
        var runtime = CreateRuntime();
        var stream = new TestStream(RoutingId.From("session-node"));
        var context = new ZLinkSessionContext(
            runtime,
            stream,
            new TestSessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var actor = new ActorRef("actor-stale-token", 1, "actors", RoutingId.From("actor-node"));
        await BindWithDescriptorFixtureAsync(context, actor, CancellationToken.None);

        using var payload = Message.From(new byte[] { 9 });
        var result = await runtime.SendActorBoundSessionIfCurrentAsync(
            actor.ActorId,
            "not-the-current-binding-token",
            new[] { payload },
            CancellationToken.None
        );

        Assert.Equal(
            Zlink.Framework.Runtime.Messaging.ZLinkOneWaySubmitStatus.RouteNotConnected,
            result.Status
        );
        Assert.Empty(stream.Writes);
    }

    private static ZLinkFrameworkRuntime CreateRuntime(
        IZLinkActorResolver? actorDirectory = null,
        TimeSpan? defaultRequestTimeout = null,
        ILoggerFactory? loggerFactory = null,
        IZLinkLocationStore? locationStore = null,
        TimeProvider? timeProvider = null
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Locations.StoreInstance = locationStore;
        if (defaultRequestTimeout is { } timeout)
            registration.DefaultRequestTimeout = timeout;
        if (timeProvider is not null)
            registration.TimeProvider = timeProvider;
        var services = new ServiceCollection();
        services.AddSingleton(registration);
        if (actorDirectory is not null)
            services.AddSingleton(actorDirectory);
        if (loggerFactory is not null)
            services.AddSingleton(loggerFactory);
        var provider = services.BuildServiceProvider();

        return new ZLinkFrameworkRuntime(
            provider,
            null!,
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                provider.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
    }

    private sealed class BlockingReadLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private readonly TaskCompletionSource _release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _blockReads;
        private int _blockedReadCount;

        internal int BlockedReadCount => Volatile.Read(ref _blockedReadCount);

        internal void BlockReads() => Volatile.Write(ref _blockReads, 1);

        internal void ReleaseReads()
        {
            Volatile.Write(ref _blockReads, 0);
            _release.TrySetResult();
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (Volatile.Read(ref _blockReads) != 0)
            {
                Interlocked.Increment(ref _blockedReadCount);
                await _release.Task.WaitAsync(cancellationToken);
            }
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

    private sealed record SessionPush(string Value);

    private sealed class SessionRouteLoggerFactory : ILoggerFactory
    {
        private readonly SessionRouteLogger _logger = new();

        internal IReadOnlyList<(LogLevel Level, string Message)> Entries => _logger.Entries;

        public void AddProvider(ILoggerProvider provider) => _ = provider;

        public ILogger CreateLogger(string categoryName)
        {
            _ = categoryName;
            return _logger;
        }

        public void Dispose() { }
    }

    private sealed class SessionRouteLogger : ILogger
    {
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        internal IReadOnlyList<(LogLevel Level, string Message)> Entries
        {
            get
            {
                lock (_entries)
                    return _entries.ToArray();
            }
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            _ = eventId;
            lock (_entries)
                _entries.Add((logLevel, formatter(state, exception)));
        }
    }

    private sealed class MissingActorDirectory : IZLinkActorResolver
    {
        public int Calls { get; private set; }

        public ValueTask<(ActorRef? Ref, bool RowPresent)> FindWithPresenceAsync(
            string actorId,
            CancellationToken cancellationToken = default
        )
        {
            Calls++;
            return ValueTask.FromResult<(ActorRef?, bool)>((null, false));
        }
    }

    private sealed class FixedActorDirectory(ActorRef actor) : IZLinkActorResolver
    {
        public int Calls { get; private set; }

        public ValueTask<(ActorRef? Ref, bool RowPresent)> FindWithPresenceAsync(
            string actorId,
            CancellationToken cancellationToken = default
        )
        {
            Calls++;
            return ValueTask.FromResult<(ActorRef?, bool)>(
                actor.ActorId == actorId ? (actor, true) : (null, false)
            );
        }
    }

    private sealed class TestSessionHandlerRegistry : IZLinkSessionHandlerRegistry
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

    private sealed class SealTimeProvider : TimeProvider
    {
        private readonly object _gate = new();
        private readonly HashSet<SealTimer> _timers = [];
        private long _timestamp;

        internal int ActiveTimerCount
        {
            get
            {
                lock (_gate)
                    return _timers.Count(timer => timer.IsScheduled);
            }
        }

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = new SealTimer(this, callback, state);
            lock (_gate)
            {
                _timers.Add(timer);
                timer.ChangeCore(_timestamp, dueTime, period);
            }
            return timer;
        }

        internal void Advance(TimeSpan delta)
        {
            if (delta < TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(delta));
            List<(TimerCallback Callback, object? State)> due = [];
            lock (_gate)
            {
                _timestamp = checked(_timestamp + delta.Ticks);
                foreach (var timer in _timers)
                    if (timer.TryTakeDue(_timestamp, out var callback))
                        due.Add(callback);
            }
            foreach (var callback in due)
                callback.Callback(callback.State);
        }

        private sealed class SealTimer(
            SealTimeProvider owner,
            TimerCallback callback,
            object? state
        ) : ITimer
        {
            private long? _dueAt;
            private TimeSpan _period;
            private bool _disposed;

            internal bool IsScheduled => !_disposed && _dueAt.HasValue;

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._gate)
                {
                    if (_disposed)
                        return false;
                    ChangeCore(owner._timestamp, dueTime, period);
                    return true;
                }
            }

            internal void ChangeCore(long now, TimeSpan dueTime, TimeSpan period)
            {
                _period = period;
                _dueAt = dueTime == Timeout.InfiniteTimeSpan ? null : checked(now + dueTime.Ticks);
            }

            internal bool TryTakeDue(long now, out (TimerCallback Callback, object? State) due)
            {
                if (_disposed || _dueAt is not { } dueAt || dueAt > now)
                {
                    due = default;
                    return false;
                }
                _dueAt =
                    _period > TimeSpan.Zero && _period != Timeout.InfiniteTimeSpan
                        ? checked(now + _period.Ticks)
                        : null;
                due = (callback, state);
                return true;
            }

            public void Dispose()
            {
                lock (owner._gate)
                {
                    if (_disposed)
                        return;
                    _disposed = true;
                    _dueAt = null;
                    owner._timers.Remove(this);
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private static byte[] ActorFrame(byte[] payload)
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

    private sealed class TestStream(RoutingId routingId, bool acceptsWrites = true) : IZLinkStream
    {
        public List<ZlinkStreamHeader> Headers { get; } = [];

        public bool AcceptsWrites { get; set; } = acceptsWrites;
        internal Func<bool>? Submit { get; set; }

        public string SessionId { get; } = routingId.ToHex();

        public RoutingId? RoutingId { get; } = routingId;

        public string? LocalAddr => null;

        public string? RemoteAddr => null;

        public SendFlags LastWriteFlags { get; private set; }

        public List<(byte[] Payload, SendFlags Flags)> Writes { get; } = [];

        public List<(byte[] Payload, SendFlags Flags)> ControlWrites { get; } = [];

        public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None)
        {
            if (Submit?.Invoke() == false)
                return false;
            LastWriteFlags = flags;
            var encoded = payload.Decode<byte[]>();
            if (ZLinkStreamFrameCodec.TryDecode(encoded, out var headerBytes, out var body))
            {
                var header = ZLinkStreamProtocolDefaults.DecodeHeader(headerBytes.ToArray());
                Headers.Add(header);
                if (header.Kind == ZlinkStreamMessageKind.Control)
                    ControlWrites.Add((encoded, flags));
                else
                    Writes.Add((body.ToArray(), flags));
            }
            else
                Writes.Add((encoded, flags));
            return AcceptsWrites;
        }

        public ValueTask CloseAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
