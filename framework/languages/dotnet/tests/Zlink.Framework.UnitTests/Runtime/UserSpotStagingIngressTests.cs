using System.Collections.Concurrent;
using System.Text;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class UserSpotStagingIngressTests
{
    private const string MeshName = "user-spot-staging-mesh";
    private const ulong SpotGeneration = 7;
    private const ulong StagedAuthorityGeneration = 11;
    private const ulong CommittedAuthorityGeneration = 12;
    private const ulong OwnerLeaseGeneration = 17;

    [Fact]
    public async Task Remote_staged_user_spot_confirms_send_and_message_follow_operations()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        using var directSend = Message.From("direct-send");
        using var followSend = Message.From("follow-send");
        using var followRequest = Message.From("follow-request");

        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [directSend],
                SendFlags.None,
                metadata: default
            )
        );

        var followSendOp = new MeshOperationId(41, 101);
        await source.MessageFollowSendToSpotAsync(
            sourceRid.ToHex(),
            targetRid,
            spot.SpotId,
            SpotGeneration,
            followSendOp,
            targetNodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 1,
            [followSend],
            metadata: default,
            CancellationToken.None
        );

        var followRequestOp = new MeshOperationId(41, 102);
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                followRequestOp,
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var records = await DrainSpotRecordsAsync(target, spot.SpotId, expectedCount: 3);
        Assert.Equal(3, staging.Requests.Count);
        foreach (var request in staging.Requests)
        {
            Assert.Equal(ZLinkPlacementObjectKind.UserSpot, request.ObjectKind);
            Assert.Equal(spot.SpotId, request.SpotId);
            Assert.Equal(SpotGeneration, request.SpotGeneration);
            Assert.Equal(targetNodeGeneration, request.NodeGeneration);
            Assert.Equal(CommittedAuthorityGeneration, request.AuthorityOwnerGeneration);
            Assert.Equal(OwnerLeaseGeneration, request.OwnerLeaseGeneration);
        }

        Assert.Equal(
            new[]
            {
                (MeshRecordKind.SpotSend, (byte)0, "direct-send"),
                (MeshRecordKind.SpotRequest, (byte)1, "follow-request"),
                (MeshRecordKind.SpotSend, (byte)1, "follow-send"),
            },
            records
                .Select(item => (item.Kind, item.HopCount, item.Payload))
                .OrderBy(item => item.Payload, StringComparer.Ordinal)
                .ToArray()
        );
        Assert.All(records, item => Assert.NotNull(item.Admission));
        Assert.All(records, item => Assert.False(item.ConfirmTask!.IsCompleted));

        staging.Complete(accepted: true);

        foreach (var item in records)
            Assert.True(await item.ConfirmTask!.WaitAsync(TimeSpan.FromSeconds(5)));

        var requestRecord = Assert.Single(records, item => item.Kind == MeshRecordKind.SpotRequest);
        using var reply = Message.From("request-reply");
        Assert.Equal(SubmitResult.Ok, requestRecord.Reply!([reply]));

        var completion = await WaitForCompletionAsync(source, transportRequestOp);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(0, completion.FailureErrno);
        Assert.Equal("request-reply", completion.Payload);
    }

    [Fact]
    public async Task Remote_staged_user_spot_abort_rejects_request_and_discards_one_way_sends()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        using var directSend = Message.From("direct-send");
        using var followSend = Message.From("follow-send");
        using var followRequest = Message.From("follow-request");

        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [directSend],
                SendFlags.None,
                metadata: default
            )
        );
        await source.MessageFollowSendToSpotAsync(
            sourceRid.ToHex(),
            targetRid,
            spot.SpotId,
            SpotGeneration,
            new MeshOperationId(42, 201),
            targetNodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 1,
            [followSend],
            metadata: default,
            CancellationToken.None
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(42, 202),
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var records = await DrainSpotRecordsAsync(target, spot.SpotId, expectedCount: 3);
        Assert.All(
            records.Where(item => item.Kind == MeshRecordKind.SpotSend),
            item => Assert.Null(item.Admission!.Reject)
        );
        Assert.NotNull(
            Assert
                .Single(records, item => item.Kind == MeshRecordKind.SpotRequest)
                .Admission!.Reject
        );

        staging.Complete(accepted: false);

        foreach (var item in records)
        {
            Assert.False(await item.ConfirmTask!.WaitAsync(TimeSpan.FromSeconds(5)));
            item.Admission!.Reject?.Invoke();
        }

        var completion = await WaitForCompletionAsync(source, transportRequestOp);
        Assert.Equal((int)RequestResult.Conflict, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotGenerationStale, completion.FailureErrno);
        Assert.Equal(string.Empty, completion.Payload);
    }

    [Fact]
    public async Task Remote_staged_user_spot_message_follow_requires_exact_object_generation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        using var followSend = Message.From("stale-gen-send");
        using var followRequest = Message.From("stale-gen-request");

        await source.MessageFollowSendToSpotAsync(
            sourceRid.ToHex(),
            targetRid,
            spot.SpotId,
            SpotGeneration - 1,
            new MeshOperationId(43, 301),
            targetNodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 1,
            [followSend],
            metadata: default,
            CancellationToken.None
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration - 1,
                new MeshOperationId(43, 302),
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var completion = await WaitForCompletionAsync(source, transportRequestOp);
        Assert.Equal((int)RequestResult.Conflict, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.SpotGenerationStale, completion.FailureErrno);
        Assert.Equal(0UL, target.Status().PendingApplicationMessages);
        Assert.Equal(2, staging.Requests.Count);
        Assert.All(
            staging.Requests,
            request => Assert.Equal(SpotGeneration - 1, request.SpotGeneration)
        );
    }

    [Fact]
    public async Task Local_staged_user_spot_confirms_and_aborts_send_and_message_follow_operations()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var nodeRid = RoutingId.From($"local-stage-{Guid.NewGuid():N}");
        node.SetRoutingId(nodeRid);
        node.SetObjectRole(ZLinkMeshNodeObjectRole.Server);
        node.SetBind($"inproc://local-stage-{Guid.NewGuid():N}");
        node.SetLocalOwnerLeaseGeneration(OwnerLeaseGeneration);
        var spot = (ZLinkManagedSpot)
            node.GetOrCreateReservedSpot(
                $"user-spot-{Guid.NewGuid():N}",
                SpotGeneration,
                StagedAuthorityGeneration,
                out _
            );
        var staging = new StagingTargetStub(spot.SpotId, SpotGeneration);
        node.SetCanonicalRelocationTarget(staging);
        node.Start();
        var nodeGeneration = node.Status().LifecycleGeneration;
        node.ObserveSpotAuthority(
            nodeRid,
            spot.SpotId,
            SpotGeneration,
            nodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration
        );

        // Invalid hop counts fail before mailbox admission.
        using var invalidHopPart = Message.From("invalid-hop");
        Assert.Equal(
            SubmitResult.InvalidState,
            node.MessageFollowRequestToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(44, 400),
                nodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 0,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [invalidHopPart],
                out _,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );
        Assert.Equal(
            SubmitResult.InvalidState,
            node.MessageFollowRequestToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(44, 401),
                nodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 9,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [invalidHopPart],
                out _,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        using var directSend = Message.From("local-direct-send");
        using var followSend = Message.From("local-follow-send");
        using var followRequest = Message.From("local-follow-request");

        Assert.Equal(
            SubmitResult.Ok,
            node.SendToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                [directSend],
                SendFlags.None,
                metadata: default
            )
        );
        await node.MessageFollowSendToSpotAsync(
            nodeRid.ToHex(),
            nodeRid,
            spot.SpotId,
            SpotGeneration,
            new MeshOperationId(44, 402),
            nodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 2,
            [followSend],
            metadata: default,
            CancellationToken.None
        );
        Assert.Equal(
            SubmitResult.Ok,
            node.MessageFollowRequestToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(44, 403),
                nodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 3,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [followRequest],
                out var requestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var records = await DrainSpotRecordsAsync(node, spot.SpotId, expectedCount: 3);
        Assert.Equal(
            new[]
            {
                (MeshRecordKind.SpotSend, (byte)0, "local-direct-send"),
                (MeshRecordKind.SpotSend, (byte)2, "local-follow-send"),
                (MeshRecordKind.SpotRequest, (byte)3, "local-follow-request"),
            },
            records.Select(item => (item.Kind, item.HopCount, item.Payload)).ToArray()
        );
        Assert.All(records, item => Assert.NotNull(item.Admission));
        Assert.Null(records[0].Admission!.Reject);
        Assert.Null(records[1].Admission!.Reject);
        Assert.NotNull(records[2].Admission!.Reject);

        staging.Complete(accepted: false);

        foreach (var item in records)
        {
            Assert.False(await item.ConfirmTask!.WaitAsync(TimeSpan.FromSeconds(5)));
            item.Admission!.Reject?.Invoke();
        }

        var completion = await WaitForCompletionAsync(node, requestOp);
        Assert.Equal((int)RequestResult.NotFound, completion.TerminalResult);
        Assert.Equal(0, completion.FailureErrno);

        // Once the spot publishes the committed authority generation, staging confirmation succeeds.
        staging.Reset();
        using var confirmSend = Message.From("local-confirm-send");
        using var confirmFollowSend = Message.From("local-confirm-follow-send");
        using var confirmFollowRequest = Message.From("local-confirm-follow-request");

        Assert.Equal(
            SubmitResult.Ok,
            node.SendToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                [confirmSend],
                SendFlags.None,
                metadata: default
            )
        );
        await node.MessageFollowSendToSpotAsync(
            nodeRid.ToHex(),
            nodeRid,
            spot.SpotId,
            SpotGeneration,
            new MeshOperationId(44, 404),
            nodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 1,
            [confirmFollowSend],
            metadata: default,
            CancellationToken.None
        );
        Assert.Equal(
            SubmitResult.Ok,
            node.MessageFollowRequestToSpot(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(44, 405),
                nodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [confirmFollowRequest],
                out var confirmRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var confirmedRecords = await DrainSpotRecordsAsync(node, spot.SpotId, expectedCount: 3);
        staging.Complete(accepted: true);
        foreach (var item in confirmedRecords)
            Assert.True(await item.ConfirmTask!.WaitAsync(TimeSpan.FromSeconds(5)));

        using var reply = Message.From("local-ok");
        Assert.Equal(SubmitResult.Ok, confirmedRecords[2].Reply!([reply]));
        var confirmedCompletion = await WaitForCompletionAsync(node, confirmRequestOp);
        Assert.Equal((int)RequestResult.Ok, confirmedCompletion.TerminalResult);
        Assert.Equal("local-ok", confirmedCompletion.Payload);
    }

    [Fact]
    public async Task Remote_staged_user_spot_accepts_operations_when_publication_completes_before_confirmation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        staging.OnConfirmLookup = _ =>
        {
            spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
            return null;
        };

        using var directSend = Message.From("published-direct-send");
        using var followSend = Message.From("published-follow-send");
        using var followRequest = Message.From("published-follow-request");

        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [directSend],
                SendFlags.None,
                metadata: default
            )
        );
        await source.MessageFollowSendToSpotAsync(
            sourceRid.ToHex(),
            targetRid,
            spot.SpotId,
            SpotGeneration,
            new MeshOperationId(45, 501),
            targetNodeGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration,
            messageFollowHopCount: 1,
            [followSend],
            metadata: default,
            CancellationToken.None
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 502),
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: checked(
                    (ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds()
                ),
                [followRequest],
                out var requestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var records = await DrainSpotRecordsAsync(target, spot.SpotId, expectedCount: 3);
        Assert.All(records, item => Assert.Null(item.Admission));
        Assert.Equal(
            new[]
            {
                (MeshRecordKind.SpotSend, (byte)0, "published-direct-send"),
                (MeshRecordKind.SpotRequest, (byte)1, "published-follow-request"),
                (MeshRecordKind.SpotSend, (byte)1, "published-follow-send"),
            },
            records
                .Select(item => (item.Kind, item.HopCount, item.Payload))
                .OrderBy(item => item.Payload, StringComparer.Ordinal)
                .ToArray()
        );

        var requestRecord = Assert.Single(records, item => item.Kind == MeshRecordKind.SpotRequest);
        using var reply = Message.From("published-reply");
        Assert.Equal(SubmitResult.Ok, requestRecord.Reply!([reply]));
        var completion = await WaitForCompletionAsync(source, requestOp);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal("published-reply", completion.Payload);
    }

    private static async Task<(
        RoutingId SourceRid,
        RoutingId TargetRid,
        ZLinkManagedSpot Spot,
        StagingTargetStub Staging
    )> StartPairWithStagedUserSpotAsync(ZLinkManagedMeshNode source, ZLinkManagedMeshNode target)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From($"source-{suffix}");
        var targetRid = RoutingId.From($"target-{suffix}");
        var targetEndpoint = $"inproc://user-spot-staging-{suffix}";

        source.SetRoutingId(sourceRid);
        source.SetBind($"inproc://user-spot-staging-src-{suffix}");
        source.SetObjectRole(ZLinkMeshNodeObjectRole.Server);
        source.SetLocalOwnerLeaseGeneration(OwnerLeaseGeneration);
        source.ConnectPeer(targetEndpoint, targetRid);

        target.SetRoutingId(targetRid);
        target.SetBind(targetEndpoint);
        target.SetObjectRole(ZLinkMeshNodeObjectRole.Server);
        target.SetLocalOwnerLeaseGeneration(OwnerLeaseGeneration);

        var spot = (ZLinkManagedSpot)
            target.GetOrCreateReservedSpot(
                $"user-spot-{suffix}",
                SpotGeneration,
                StagedAuthorityGeneration,
                out _
            );
        var staging = new StagingTargetStub(spot.SpotId, SpotGeneration);
        target.SetCanonicalRelocationTarget(staging);

        target.Start();
        source.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        source.ObserveSpotAuthority(
            targetRid,
            spot.SpotId,
            SpotGeneration,
            target.Status().LifecycleGeneration,
            CommittedAuthorityGeneration,
            OwnerLeaseGeneration
        );
        return (sourceRid, targetRid, spot, staging);
    }

    private static async Task<List<CapturedRecord>> DrainSpotRecordsAsync(
        ZLinkManagedMeshNode node,
        string spotId,
        int expectedCount
    )
    {
        var captured = new List<CapturedRecord>(expectedCount);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var ready = new MeshReadyBatch();
        while (captured.Count < expectedCount)
        {
            ready.Reset();
            node.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            var matched = false;
            for (var i = 0; i < ready.Count; i++)
            {
                if (ready[i].OwnerKind != MeshOwnerKind.Spot || ready[i].SpotId != spotId)
                    continue;
                matched = true;
                using var claim = ready.TakeClaim(i);
                using var batch = new MeshReceiveBatch();
                while (claim.Receive(batch, RecvFlags.DontWait))
                {
                    for (var index = 0; index < batch.Count; index++)
                    {
                        var record = batch[index];
                        var parts = batch.RetainMessage(index);
                        try
                        {
                            var payload = string.Concat(
                                parts.Select(part => Encoding.UTF8.GetString(part.AsReadOnlySpan()))
                            );
                            var admission = record.SpotTargetAdmission;
                            var confirmTask = admission?.Confirm();
                            captured.Add(
                                new CapturedRecord(
                                    record.Kind,
                                    record.MessageFollowHopCount,
                                    payload,
                                    admission,
                                    confirmTask,
                                    record.Kind == MeshRecordKind.SpotRequest ? record.Reply : null
                                )
                            );
                        }
                        finally
                        {
                            ZLinkMessageParts.DisposeAll(parts);
                        }
                    }
                    batch.Reset();
                }
            }
            if (!matched)
                await Task.Delay(10, deadline.Token);
        }
        return captured;
    }

    private static async Task<(
        int TerminalResult,
        int FailureErrno,
        string Payload
    )> WaitForCompletionAsync(ZLinkManagedMeshNode node, MeshOperationId operationId)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var ready = new MeshReadyBatch();
        while (true)
        {
            ready.Reset();
            node.DrainReady(MeshReadyDomains.Infrastructure, ready, RecvFlags.DontWait);
            for (var i = 0; i < ready.Count; i++)
            {
                using var claim = ready.TakeClaim(i);
                using var batch = new MeshReceiveBatch();
                while (claim.Receive(batch, RecvFlags.DontWait))
                {
                    for (var index = 0; index < batch.Count; index++)
                    {
                        var record = batch[index];
                        if (
                            record.Kind != MeshRecordKind.Completion
                            || record.OperationId != operationId
                        )
                            continue;
                        var parts = batch.RetainMessage(index);
                        try
                        {
                            var payload = string.Concat(
                                parts.Select(part => Encoding.UTF8.GetString(part.AsReadOnlySpan()))
                            );
                            return (record.TerminalResult, record.FailureErrno, payload);
                        }
                        finally
                        {
                            ZLinkMessageParts.DisposeAll(parts);
                        }
                    }
                    batch.Reset();
                }
            }
            await Task.Delay(10, deadline.Token);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition())
            await Task.Delay(10, deadline.Token);
    }

    private sealed record CapturedRecord(
        MeshRecordKind Kind,
        byte HopCount,
        string Payload,
        SpotTargetAdmission? Admission,
        Task<bool>? ConfirmTask,
        Func<IReadOnlyList<Message>, SubmitResult>? Reply
    );

    private sealed class StagingTargetStub(string expectedSpotId, ulong expectedGeneration)
        : ICanonicalRelocationTarget
    {
        private TaskCompletionSource<bool> _decision = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal ConcurrentQueue<SpotRelocationIngress> Requests { get; } = new();
        internal Func<SpotRelocationIngress, Func<Task<bool>>?>? OnConfirmLookup { get; set; }

        internal void Complete(bool accepted) => _decision.TrySetResult(accepted);

        internal void Reset() =>
            _decision = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Func<Task<bool>>? ConfirmSpotIngress(
            SpotRelocationIngress request,
            CancellationToken cancellationToken
        )
        {
            Requests.Enqueue(request);
            if (OnConfirmLookup is { } lookup)
                return lookup(request);
            if (
                request.ObjectKind != ZLinkPlacementObjectKind.UserSpot
                || request.SpotId != expectedSpotId
                || request.SpotGeneration != expectedGeneration
            )
                return null;
            var current = _decision.Task;
            return () => current;
        }

        public void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) { }

        public bool TrySubmitSourceMembershipLeave(
            RoutingId sender,
            ulong senderGeneration,
            Pb.ActorLeft command
        ) => false;

        public ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            ZLinkRelocationEnvelope envelope,
            RoutingId authenticatedSourceNodeRid,
            ZLinkCanonicalRelocationPreparationLease lease,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public void ReadySubmitted(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) { }

        public void ReadySubmissionFailed(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) { }

        public ValueTask AbortPreparedAsync(
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            RoutingId authenticatedSourceNodeRid
        ) => throw new NotSupportedException();

        public ValueTask StageDataAsync(
            ZLinkServiceWireCodec.RelocationDataRecord data,
            RoutingId authenticatedSourceNodeRid,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask CutoverAsync(
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            RoutingId authenticatedSourceNodeRid,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();
    }
}
