using System.Reflection;
using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceWireSessionRelocationCodecTests
{
    [Fact]
    public async Task Malformed_command_42_records_invalid_frame_dispatch_error()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "malformed-seal");
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var activities =
            new System.Collections.Concurrent.ConcurrentQueue<System.Diagnostics.Activity>();
        using var listener = new System.Diagnostics.ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (
                ref System.Diagnostics.ActivityCreationOptions<System.Diagnostics.ActivityContext> _
            ) => System.Diagnostics.ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activities.Enqueue,
        };
        System.Diagnostics.ActivitySource.AddActivityListener(listener);
        node.SetFlowTracer(new ZLinkMessageFlowTracer(options));

        var sourceRid = RoutingId.From("malformed-command-42-source");
        var malformed = Pb.ServiceRecord.Parser.ParseFrom(ReadGolden("sessionRelocationSeal"));
        malformed.SessionRelocationSeal.TargetNodeGeneration = 0;
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                malformed.ToByteArray(),
                out var decoded,
                out _
            )
        );
        node.ObserveInvalidServiceRecord(sourceRid, decoded);
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var error = Assert.Single(
            activities.Where(item => Equals(item.GetTagItem("event_id"), "zlink.dispatch_error"))
        );
        Assert.Equal("failed", error.GetTagItem("outcome"));
        Assert.Equal("stream", error.GetTagItem("surface"));
        Assert.Equal("control", error.GetTagItem("message_kind"));
        Assert.Equal("invalid_frame", error.GetTagItem("reason"));
        Assert.Equal("drop", error.GetTagItem("action"));
        Assert.Equal(sourceRid.ToHex(), error.GetTagItem("source_rid"));
    }

    [Fact]
    public async Task Seal_without_descriptor_records_location_unavailable_drop()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "seal-no-descriptor");
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var events =
            new System.Collections.Concurrent.ConcurrentQueue<System.Diagnostics.Activity>();
        using var listener = new System.Diagnostics.ActivityListener
        {
            ShouldListenTo = source => source.Name == ZLinkTelemetry.ActivitySourceName,
            Sample = (
                ref System.Diagnostics.ActivityCreationOptions<System.Diagnostics.ActivityContext> _
            ) => System.Diagnostics.ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = events.Enqueue,
        };
        System.Diagnostics.ActivitySource.AddActivityListener(listener);
        node.SetFlowTracer(new ZLinkMessageFlowTracer(options));
        var seal = Seal();
        var sourceRid = RoutingId.From("seal-source-" + Guid.NewGuid().ToString("N"));
        seal = seal with
        {
            Coordinator = seal.Coordinator with { NodeRid = sourceRid },
            Actor = seal.Actor with { TargetNodeRid = sourceRid },
        };
        node.ProcessSessionRelocationSeal(
            seal.Coordinator.NodeRid,
            seal.Coordinator.NodeGeneration,
            seal
        );
        global::Zlink.Framework.UnitTests.MessageFlowDeliveryTests.WaitForDelivery();
        var drop = Assert.Single(
            events.Where(item =>
                Equals(item.GetTagItem("packet_name"), "sessionRelocationSeal")
                && Equals(item.GetTagItem("source_rid"), sourceRid.ToHex())
            )
        );
        Assert.Equal("dropped", drop.GetTagItem("phase"));
        Assert.Equal("dropped", drop.GetTagItem("outcome"));
        Assert.Equal("stream", drop.GetTagItem("surface"));
        Assert.Equal("control", drop.GetTagItem("message_kind"));
        Assert.Equal("location_unavailable", drop.GetTagItem("reason"));
    }

    [Fact]
    public void Command_42_preserves_target_fence_and_rejects_empty_fields()
    {
        var record = Seal() with { TargetNodeGeneration = ulong.MaxValue };
        var encoded = ZLinkServiceWireCodec.EncodeSessionRelocationSeal(record);
        var wire = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        Assert.Equal(ulong.MaxValue, wire.SessionRelocationSeal.TargetNodeGeneration);
        Assert.Equal(
            record.TargetNodeRid.ToBytes().ToArray(),
            wire.SessionRelocationSeal.TargetNodeRid.ToByteArray()
        );
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSeal(
                encoded,
                out var decoded,
                out _
            )
        );
        Assert.Equal(record, decoded);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(
                record with
                {
                    TargetNodeRid = default,
                }
            )
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(
                record with
                {
                    TargetNodeGeneration = 0,
                }
            )
        );
        wire.SessionRelocationSeal.TargetNodeGeneration = 0;
        encoded = wire.ToByteArray();
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSeal(
                encoded,
                out _,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, error);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Participant_uses_first_command43_and_ignores_later_results(bool absentFirst)
    {
        var first = absentFirst ? Pb.SessionSealResult.BindingAbsent : Pb.SessionSealResult.Sealed;
        var later = absentFirst ? Pb.SessionSealResult.Sealed : Pb.SessionSealResult.BindingAbsent;
        var seal = Seal();
        var pending = new ZLinkManagedMeshNode.PendingSessionRelocationSeal(
            System.Security.Cryptography.SHA256.HashData(
                ZLinkServiceWireCodec.EncodeSessionRelocationSeal(seal)
            ),
            seal
        );
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            seal.RelocationId,
            seal.Coordinator,
            seal.Actor,
            seal.Session,
            first
        );
        Assert.False(
            pending.TryComplete(
                response with
                {
                    Actor = response.Actor with { OwnerLeaseGeneration = 9 },
                }
            )
        );
        Assert.False(pending.Completion.Task.IsCompleted);
        Assert.True(pending.TryComplete(response));
        Assert.False(pending.TryComplete(response with { RelocationId = new(8, 9) }));
        Assert.False(
            pending.TryComplete(
                response with
                {
                    Coordinator = response.Coordinator with { OwnerId = "changed" },
                }
            )
        );
        Assert.False(
            pending.TryComplete(
                response with
                {
                    Actor = response.Actor with { OwnerLeaseGeneration = 9 },
                }
            )
        );
        Assert.False(
            pending.TryComplete(
                response with
                {
                    Session = response.Session with { BindingGeneration = 9 },
                }
            )
        );
        Assert.True(pending.TryComplete(response with { SealResult = later }));
        Assert.Equal(response, await pending.Completion.Task);
    }

    [Fact]
    public async Task Order_check_rejects_delayed_43_after_same_rid_reconnect()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "order");
        var seal = Seal();
        source.SetRoutingId(seal.Coordinator.NodeRid);
        var owner = RoutingId.From("order-owner");
        var address = $"inproc://source-{Guid.NewGuid():N}";
        source.SetBind(address);
        source.Start();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = limit.Token;
        async Task ConnectAsync(ZLinkManagedMeshNode peer)
        {
            var endpoint = $"inproc://owner-{Guid.NewGuid():N}";
            peer.SetRoutingId(owner);
            peer.SetBind(endpoint);
            peer.ConnectPeer(address, source.RoutingId);
            source.ConnectPeer(endpoint, owner);
            peer.Start();
            while (source.Status().AdmittedPeerCount == 0 || peer.Status().AdmittedPeerCount == 0)
            {
                token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        await using var original = new ZLinkManagedMeshNode(context, "order");
        await ConnectAsync(original);
        seal = seal with
        {
            Session = seal.Session with
            {
                SessionOwnerNodeRid = owner,
                SessionOwnerNodeGeneration = original.Status().LifecycleGeneration,
            },
        };
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(owner, seal);
        var reply = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            seal.RelocationId,
            seal.Coordinator,
            seal.Actor,
            seal.Session,
            Pb.SessionSealResult.Sealed
        );
        // A turn on the same binding completes only after the preceding 42 was submitted.
        Task WaitForSubmissionAsync() =>
            source.ScheduleBindingSubmissionAsync(
                new ZLinkManagedMeshNode.BoundSessionOrderKey(
                    seal.Actor.Actor.ActorId,
                    seal.Session.SessionOwnerNodeRid,
                    seal.Session.SessionRid,
                    seal.Session.BindingGeneration
                ),
                _ => ValueTask.CompletedTask,
                token
            );

        // The raw peer has no Session handler. Supply only the first 43 and
        // hold the second until a replacement connection owns the same RID.
        var timeout = TimeSpan.FromSeconds(10);
        var first = source.SealSessionRelocationAsync(owner, seal, timeout, token).AsTask();
        await WaitForSubmissionAsync();
        Assert.False(first.IsCompleted);
        source.ProcessSessionRelocationSealed(owner, reply);
        Assert.Equal(reply, await first);
        source.BeginSessionOrderCheck(owner, seal);
        var check = source.SealSessionRelocationAsync(owner, seal, timeout, token).AsTask();
        await WaitForSubmissionAsync();
        Assert.False(check.IsCompleted);
        var connection = source.RequireDirectPeer(owner).Connection;
        source.DisconnectPeer(owner);
        Assert.True(connection.IsCancellationRequested);
        original.DisconnectPeer(source.RoutingId);
        await using var replacement = new ZLinkManagedMeshNode(context, "order");
        await ConnectAsync(replacement);
        Assert.NotEqual(connection, source.RequireDirectPeer(owner).Connection);
        source.ProcessSessionRelocationSealed(owner, reply);
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => check);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.False(token.IsCancellationRequested);
        Assert.False(source._sessionRelocationSealReplyTerminals.ContainsKey(key));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Order_check_consumes_a_fresh_43(bool bindingAbsent)
    {
        var final = bindingAbsent
            ? Pb.SessionSealResult.BindingAbsent
            : Pb.SessionSealResult.Sealed;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session-order");
        var request = Seal();
        var source = request.Session.SessionOwnerNodeRid;
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(source, request);
        var fingerprint = System.Security.Cryptography.SHA256.HashData(
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(request)
        );
        var first = new ZLinkManagedMeshNode.PendingSessionRelocationSeal(fingerprint, request);
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session,
            Pb.SessionSealResult.Sealed
        );
        Assert.True(first.TryComplete(response));
        Assert.True(node._sessionRelocationSealReplyTerminals.TryAdd(key, first));
        node.BeginSessionOrderCheck(source, request);
        Assert.False(node._sessionRelocationSealReplyTerminals.ContainsKey(key));
        using var connection = new CancellationTokenSource();
        var second = node.GetOrReplacePendingSessionRelocationSeal(
            key,
            fingerprint,
            request,
            connection.Token
        );
        var binding = new ZLinkManagedMeshNode.BoundSessionOrderKey(
            request.Actor.Actor.ActorId,
            request.Session.SessionOwnerNodeRid,
            request.Session.SessionRid,
            request.Session.BindingGeneration
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = node.ScheduleBindingSubmissionAsync(
            binding,
            token => new ValueTask(release.Task.WaitAsync(token)),
            CancellationToken.None
        );
        var submit = second.SubmitAsync(
            node,
            (_, submissionState) =>
            {
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Submitting
                );
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Accepted
                );
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        await node.ScheduleBindingSubmissionAsync(
            binding with
            {
                Generation = binding.Generation + 1,
            },
            _ => ValueTask.CompletedTask,
            CancellationToken.None
        );
        try
        {
            Assert.False(submit.IsCompleted);
            node.ProcessSessionRelocationSealed(source, response);
            Assert.False(second.Completion.Task.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        await Task.WhenAll(held, submit);
        node.ProcessSessionRelocationSealed(source, response with { SealResult = final });
        Assert.Equal(final, (await second.Completion.Task).SealResult);
        Assert.Equal(Pb.SessionSealResult.Sealed, (await first.Completion.Task).SealResult);
    }

    [Fact]
    public async Task Order_check_discards_43_when_42_is_backpressured()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session-order");
        var request = Seal();
        var source = request.Session.SessionOwnerNodeRid;
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(source, request);
        using var connection = new CancellationTokenSource();
        var pending = node.GetOrReplacePendingSessionRelocationSeal(
            key,
            System.Security.Cryptography.SHA256.HashData(
                ZLinkServiceWireCodec.EncodeSessionRelocationSeal(request)
            ),
            request,
            connection.Token
        );
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session
        );
        var submission = pending.SubmitAsync(
            node,
            (_, submissionState) =>
            {
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Submitting
                );
                node.ProcessSessionRelocationSealed(source, response);
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Rejected
                );
                return ValueTask.FromException(new InvalidOperationException("Backpressured."));
            },
            CancellationToken.None
        );

        await Assert.ThrowsAsync<InvalidOperationException>(() => submission);
        Assert.False(pending.Completion.Task.IsCompleted);
        Assert.False(node._sessionRelocationSealReplyTerminals.ContainsKey(key));
    }

    [Fact]
    public async Task Order_check_accepts_43_buffered_during_accepted_42_submission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session-order");
        var request = Seal();
        var source = request.Session.SessionOwnerNodeRid;
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(source, request);
        using var connection = new CancellationTokenSource();
        var pending = node.GetOrReplacePendingSessionRelocationSeal(
            key,
            System.Security.Cryptography.SHA256.HashData(
                ZLinkServiceWireCodec.EncodeSessionRelocationSeal(request)
            ),
            request,
            connection.Token
        );
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session
        );
        var submission = pending.SubmitAsync(
            node,
            (_, submissionState) =>
            {
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Submitting
                );
                node.ProcessSessionRelocationSealed(source, response);
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Accepted
                );
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        await submission;
        Assert.Equal(response, await pending.Completion.Task);
    }

    [Fact]
    public async Task Order_check_replaces_pending_from_a_different_connection()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session-order");
        using var oldConnection = new CancellationTokenSource();
        using var newConnection = new CancellationTokenSource();
        var request = Seal();
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(
            request.Session.SessionOwnerNodeRid,
            request
        );
        var fingerprint = System.Security.Cryptography.SHA256.HashData(
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(request)
        );
        var oldPending = node.GetOrReplacePendingSessionRelocationSeal(
            key,
            fingerprint,
            request,
            oldConnection.Token
        );
        oldConnection.Cancel();
        var newPending = node.GetOrReplacePendingSessionRelocationSeal(
            key,
            fingerprint,
            request,
            newConnection.Token
        );
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session
        );
        var binding = new ZLinkManagedMeshNode.BoundSessionOrderKey(
            request.Actor.Actor.ActorId,
            request.Session.SessionOwnerNodeRid,
            request.Session.SessionRid,
            request.Session.BindingGeneration
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = node.ScheduleBindingSubmissionAsync(
            binding,
            token => new ValueTask(release.Task.WaitAsync(token)),
            CancellationToken.None
        );
        var submit = newPending.SubmitAsync(
            node,
            (_, submissionState) =>
            {
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Submitting
                );
                submissionState(
                    ZLinkManagedMeshNode.PendingSessionRelocationSeal.SubmissionState.Accepted
                );
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        Assert.NotSame(oldPending, newPending);
        Assert.False(submit.IsCompleted);
        node.ProcessSessionRelocationSealed(request.Session.SessionOwnerNodeRid, response);
        Assert.False(newPending.Completion.Task.IsCompleted);
        Assert.False(node._sessionRelocationSealReplyTerminals.ContainsKey(key));
        release.TrySetResult();
        await Task.WhenAll(held, submit);
        Assert.False(newPending.Completion.Task.IsCompleted);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Late_command43_validates_fields_for_pending_and_terminal(bool terminal)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "session-seal-replies");
        await using var monitor = node.OpenMonitor();
        var request = Seal();
        var response = new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
            request.RelocationId,
            request.Coordinator,
            request.Actor,
            request.Session
        );
        var pending = new ZLinkManagedMeshNode.PendingSessionRelocationSeal(
            System.Security.Cryptography.SHA256.HashData(
                ZLinkServiceWireCodec.EncodeSessionRelocationSeal(request)
            ),
            request
        );
        Assert.True(pending.TryComplete(response));
        var key = ZLinkManagedMeshNode.PendingSessionRelocationKey.Create(
            request.Session.SessionOwnerNodeRid,
            request
        );
        var added = terminal
            ? node._sessionRelocationSealReplyTerminals.TryAdd(key, pending)
            : node._pendingSessionRelocationSeals.TryAdd(key, pending);
        Assert.True(added);
        node.ProcessSessionRelocationSealed(
            request.Session.SessionOwnerNodeRid,
            response with
            {
                SealResult = Pb.SessionSealResult.BindingAbsent,
            }
        );
        Assert.Equal(0UL, monitor.Status().ProtocolErrors);
        node.ProcessSessionRelocationSealed(
            request.Session.SessionOwnerNodeRid,
            response with
            {
                Coordinator = response.Coordinator with { OwnerId = "changed" },
            }
        );
        node.ProcessSessionRelocationSealed(
            request.Session.SessionOwnerNodeRid,
            response with
            {
                Actor = response.Actor with { OwnerLeaseGeneration = 9 },
            }
        );
        node.ProcessSessionRelocationSealed(
            request.Session.SessionOwnerNodeRid,
            response with
            {
                Session = response.Session with { BindingGeneration = 9 },
            }
        );
        Assert.Equal(3UL, monitor.Status().ProtocolErrors);
        Assert.Equal(response, await pending.Completion.Task);
    }

    [Fact]
    public void Commands_42_through_44_match_the_shared_golden_vectors()
    {
        var golden = Pb
            .ServiceRecord.Parser.ParseFrom(ReadGolden("sessionRelocationSeal"))
            .SessionRelocationSeal;
        var seal = Seal() with
        {
            TargetNodeRid = RoutingId.From(golden.TargetNodeRid.Span),
            TargetNodeGeneration = golden.TargetNodeGeneration,
        };
        AssertGoldenRoundTrip(
            "sessionRelocationSeal",
            seal,
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal,
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSeal
        );

        AssertGoldenRoundTrip(
            "sessionRelocationSealed",
            new ZLinkServiceWireCodec.SessionRelocationSealedRecord(
                seal.RelocationId,
                seal.Coordinator,
                seal.Actor,
                seal.Session
            ),
            ZLinkServiceWireCodec.EncodeSessionRelocationSealed,
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSealed
        );

        AssertGoldenRoundTrip(
            "sessionRelocationRouteCommit",
            Route(
                ZLinkRelocationRole.Target,
                ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                    11,
                    12,
                    RoutingId.From("target"),
                    4,
                    5
                )
            ),
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute,
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationRoute
        );

        AssertGoldenRoundTrip(
            "sessionRelocationRouteAbort",
            Route(
                ZLinkRelocationRole.Source,
                ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(11)
            ),
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute,
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationRoute
        );
    }

    [Fact]
    public void Session_relocation_DTOs_exclude_sequence_high_water_and_reply()
    {
        Assert.Equal(
            new[] { "RelocationId", "Coordinator", "Actor", "Session", "SealResult" },
            PublicPropertyNames<ZLinkServiceWireCodec.SessionRelocationSealedRecord>()
        );
        Assert.Equal(
            new[]
            {
                "Action",
                "PreviousAuthorityOwnerGeneration",
                "TargetAuthorityOwnerGeneration",
                "TargetNodeRid",
                "TargetNodeGeneration",
                "TargetOwnerLeaseGeneration",
                "CurrentAuthorityOwnerGeneration",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord>()
        );
    }

    [Fact]
    public void Session_relocation_roles_follow_the_exact_source_target_contract()
    {
        var seal = Seal();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(
                seal with
                {
                    SenderRole = ZLinkRelocationRole.Coordinator,
                }
            )
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationSeal(
                seal with
                {
                    SenderRole = ZLinkRelocationRole.Target,
                }
            )
        );

        var commit = Route(
            ZLinkRelocationRole.Target,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                11,
                12,
                RoutingId.From("target"),
                4,
                5
            )
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute(
                commit with
                {
                    SenderRole = ZLinkRelocationRole.Coordinator,
                }
            )
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute(
                commit with
                {
                    SenderRole = ZLinkRelocationRole.Source,
                }
            )
        );

        var abort = Route(
            ZLinkRelocationRole.Source,
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(11)
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute(
                abort with
                {
                    SenderRole = ZLinkRelocationRole.Coordinator,
                }
            )
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSessionRelocationRoute(
                abort with
                {
                    SenderRole = ZLinkRelocationRole.Target,
                }
            )
        );
    }

    [Fact]
    public void Reserved_command_45_is_not_accepted_as_session_route()
    {
        var route = Pb
            .ServiceRecord.Parser.ParseFrom(ReadGolden("sessionRelocationRouteCommit"))
            .SessionRelocationRoute;
        using var stream = new MemoryStream();
        using var writer = new CodedOutputStream(stream);
        writer.WriteTag(45, WireFormat.WireType.LengthDelimited);
        writer.WriteMessage(route);
        writer.Flush();
        var encoded = stream.ToArray();

        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationRoute(
                encoded,
                out _,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, error);
        Assert.DoesNotContain("SessionRelocationRouted", Enum.GetNames<WireCommand>());
    }

    private delegate bool TryDecode<T>(
        ReadOnlySpan<byte> bytes,
        out T value,
        out ZLinkServiceWireCodec.DecodeError error
    );

    private static void AssertGoldenRoundTrip<T>(
        string name,
        T value,
        Func<T, byte[]> encode,
        TryDecode<T> decode
    )
    {
        var encoded = encode(value);
        Assert.Equal(ReadGolden(name), encoded);
        Assert.True(decode(encoded, out var decoded, out var error));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(value, decoded);
        Assert.Equal(encoded, encode(decoded));

        Assert.False(decode(encoded[..^1], out _, out var truncated));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
        Assert.False(decode([.. encoded, 0], out _, out var trailing));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailing);

        using var head = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded);
        using var extra = Message.From(new byte[] { 1 });
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([head], out _));
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([head, extra], out _));
    }

    private static string[] PublicPropertyNames<T>() =>
        typeof(T)
            .GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Select(static property => property.Name)
            .ToArray();

    private static ZLinkServiceWireCodec.SessionRelocationSealRecord Seal()
    {
        var actor = new ZLinkServiceWireCodec.SessionActorIdentityRecord("actor-1", 5);
        return new ZLinkServiceWireCodec.SessionRelocationSealRecord(
            new ZLinkServiceWireCodec.RelocationWireId(7, 9),
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                "coordinator",
                3,
                RoutingId.From("source"),
                2,
                "store-v17"
            ),
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                actor,
                RoutingId.From("source"),
                2,
                11,
                13
            ),
            new ZLinkServiceWireCodec.SessionOwnerFenceRecord(
                RoutingId.From("source"),
                2,
                "session-owner",
                8,
                RoutingId.From("session"),
                6
            ),
            RoutingId.From("target"),
            3
        );
    }

    private static ZLinkServiceWireCodec.SessionRelocationRouteRecord Route(
        ZLinkRelocationRole senderRole,
        ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord route
    )
    {
        var seal = Seal();
        return new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            seal.RelocationId,
            seal.Coordinator,
            senderRole,
            seal.Actor.Actor,
            seal.Session,
            route
        );
    }

    [Theory]
    [InlineData("sessionRelocationSealed", "sealed")]
    [InlineData("sessionRelocationBindingAbsent", "bindingAbsent")]
    public void SealResult_RuntimeRoundTripsBothResults(string name, string result)
    {
        var bytes = ReadGolden(name);
        var generated = Pb.ServiceRecord.Parser.ParseFrom(bytes);
        Assert.Null(ServiceWireValidator.Validate(generated, new()));
        var expected =
            result == "sealed" ? Pb.SessionSealResult.Sealed : Pb.SessionSealResult.BindingAbsent;
        Assert.Equal(expected, generated.SessionRelocationSealed.SealResult);
        Assert.Equal(bytes, generated.ToByteArray());
        var accepted = ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSealed(
            bytes,
            out var runtimeRecord,
            out var error
        );
        Assert.True(accepted);
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(expected, runtimeRecord.SealResult);
        Assert.Equal(bytes, ZLinkServiceWireCodec.EncodeSessionRelocationSealed(runtimeRecord));
    }

    [Theory]
    [InlineData("missingSealResult")]
    [InlineData("zeroSealResult")]
    [InlineData("unknownSealResult")]
    [InlineData("trailingSealResult")]
    public void SealResult_MalformedBytesAreRejected(string name)
    {
        var bytes =
            name == "zeroSealResult" ? ExplicitZeroSealResult() : ReadGolden(name, "reject");
        if (name == "trailingSealResult")
            Assert.Throws<InvalidProtocolBufferException>(() =>
                Pb.ServiceRecord.Parser.ParseFrom(bytes)
            );
        else
            Assert.NotNull(
                ServiceWireValidator.Validate(Pb.ServiceRecord.Parser.ParseFrom(bytes), new())
            );
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeSessionRelocationSealed(bytes, out _, out _)
        );
    }

    private static byte[] ExplicitZeroSealResult()
    {
        var missing = Pb.ServiceRecord.Parser.ParseFrom(ReadGolden("missingSealResult", "reject"));
        using var body = new MemoryStream();
        missing.SessionRelocationSealed.WriteTo(body);
        using (var field = new CodedOutputStream(body, leaveOpen: true))
        {
            field.WriteTag(
                Pb.SessionRelocationSealed.SealResultFieldNumber,
                WireFormat.WireType.Varint
            );
            field.WriteEnum(0);
        }
        using var output = new MemoryStream();
        using var record = new CodedOutputStream(output);
        record.WriteTag(
            Pb.ServiceRecord.SessionRelocationSealedFieldNumber,
            WireFormat.WireType.LengthDelimited
        );
        record.WriteBytes(ByteString.CopyFrom(body.ToArray()));
        record.Flush();
        return output.ToArray();
    }

    private static byte[] ReadGolden(string name, string section = "canonical")
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/session-relocation-barrier-v2.json"
        );
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));
        var fixture = document
            .RootElement.GetProperty(section)
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);
        return Convert.FromHexString(fixture.GetProperty("framesHex")[0].GetString()!);
    }
}
