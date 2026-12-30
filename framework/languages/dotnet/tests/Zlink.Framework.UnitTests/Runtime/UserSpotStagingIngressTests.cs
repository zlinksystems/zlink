using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class UserSpotStagingIngressTests
{
    private const string MeshName = "user-spot-staging-mesh";
    private const string RelocatableUserSpotType = "user-spot-staging-relocatable";
    private const ulong SpotGeneration = 7;
    private const ulong StagedAuthorityGeneration = 11;
    private const ulong CommittedAuthorityGeneration = 12;
    private const ulong OwnerLeaseGeneration = 17;

    [Fact]
    public void Reading_the_prepared_generation_cannot_retire_the_published_origin()
    {
        var source = RoutingId.From("source");
        var published = new ZLinkRelocationOrigin(
            source,
            7,
            StagedAuthorityGeneration,
            CommittedAuthorityGeneration,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
        );
        ZLinkRelocationOrigin? origin = published;
        var observed = new ObservedAuthority(
            1,
            StagedAuthorityGeneration,
            OwnerLeaseGeneration,
            RoutingId.From("other"),
            7
        );
        var prepared = StagedAuthorityGeneration;
        Assert.False(ZLinkRelocationOrigin.Matches(ref origin, observed, prepared));
        Assert.Same(published, origin);
        Assert.False(
            ZLinkRelocationOrigin.Matches(ref origin, observed, CommittedAuthorityGeneration)
        );
        Assert.True(
            ZLinkRelocationOrigin.Matches(
                ref origin,
                observed with
                {
                    SourceNodeRid = source,
                },
                CommittedAuthorityGeneration
            )
        );

        var elapsed = Stopwatch.GetElapsedTime(0);
        origin = published with
        {
            FollowUntil = elapsed - ZLinkManagedMeshNode.DefaultServiceRequestTimeout,
        };
        Assert.False(
            ZLinkRelocationOrigin.Matches(ref origin, observed, CommittedAuthorityGeneration)
        );
        Assert.Null(origin);
    }

    [Fact]
    public void A_previous_owner_probe_cannot_claim_an_operation_after_follow_expires()
    {
        var source = RoutingId.From("source");
        ZLinkRelocationOrigin? origin = new(
            source,
            7,
            StagedAuthorityGeneration,
            CommittedAuthorityGeneration,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
        );
        var previous = new ObservedAuthority(
            1,
            StagedAuthorityGeneration,
            OwnerLeaseGeneration,
            source,
            7,
            new MeshOperationId(45, 101)
        );
        var current = previous with { AuthorityOwnerGeneration = CommittedAuthorityGeneration };
        Assert.True(
            ZLinkRelocationOrigin.Matches(ref origin, previous, CommittedAuthorityGeneration)
        );
        Assert.True(Receive(previous with { OperationId = new MeshOperationId(45, 102) }));
        origin = origin! with { FollowUntil = Stopwatch.GetElapsedTime(0) };
        Assert.True(Receive(current));
        Assert.False(Receive(previous));
        Assert.False(Receive(current with { OperationId = new MeshOperationId(45, 102) }));

        bool Receive(ObservedAuthority authority) =>
            ZLinkRelocationOrigin.Decide(
                ref origin,
                authority,
                CommittedAuthorityGeneration,
                generation: SpotGeneration
            ) == DeliveryDecision.Accepted;
    }

    [Fact]
    public async Task Store_confirmation_and_publication_share_one_spot_delivery()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var committed = new ZLinkRelocationOrigin(
            sourceRid,
            source.Status().LifecycleGeneration,
            StagedAuthorityGeneration,
            CommittedAuthorityGeneration,
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
        );
        spot.InstallAuthority(committed with { CommittedOwner = StagedAuthorityGeneration });
        staging.OnConfirmLookup = ingress =>
            async () =>
            {
                if (
                    committed.Accepts(
                        ingress.SourceNodeRid,
                        ingress.SourceNodeGeneration,
                        ingress.AuthorityOwnerGeneration
                    )
                )
                    ingress.ConfirmedOrigin = committed;
                using var stopReader = new CancellationTokenSource();
                using var readerStarted = new ManualResetEventSlim();
                var tornAuthorityObserved = 0;
                var authorityReadCount = 0;
                var authorityTransitionCount = 0;
                long observedOwner = 0;
                var authorityReader = Task.Run(() =>
                {
                    readerStarted.Set();
                    while (!stopReader.IsCancellationRequested)
                    {
                        var authority = spot.Authority;
                        Interlocked.Increment(ref authorityReadCount);
                        if (
                            Interlocked.Exchange(ref observedOwner, (long)authority.Owner)
                            != (long)authority.Owner
                        )
                            Interlocked.Increment(ref authorityTransitionCount);
                        if (authority.Origin?.CommittedOwner != authority.Owner)
                            Interlocked.Exchange(ref tornAuthorityObserved, 1);
                    }
                });
                readerStarted.Wait();
                await WaitUntilAsync(() => Volatile.Read(ref authorityReadCount) > 0);
                var stagedAuthority = spot.Authority;
                for (var index = 0; index < 256; index++)
                {
                    var nextOwner =
                        index % 2 == 0 ? CommittedAuthorityGeneration : StagedAuthorityGeneration;
                    spot.InstallAuthority(committed with { CommittedOwner = nextOwner });
                    await WaitUntilAsync(() => Volatile.Read(ref observedOwner) == (long)nextOwner);
                }
                spot.InstallAuthority(committed);
                await WaitUntilAsync(() =>
                    Volatile.Read(ref observedOwner) == (long)committed.CommittedOwner
                );
                var committedAuthority = spot.Authority;
                stopReader.Cancel();
                await authorityReader;
                Assert.True(Volatile.Read(ref authorityReadCount) > 0);
                Assert.True(Volatile.Read(ref authorityTransitionCount) > 0);
                Assert.NotSame(stagedAuthority, committedAuthority);
                Assert.Equal(stagedAuthority.Owner, stagedAuthority.Origin?.CommittedOwner);
                Assert.Equal(committedAuthority.Owner, committedAuthority.Origin?.CommittedOwner);
                Assert.Equal(0, Volatile.Read(ref tornAuthorityObserved));
                return ingress.ConfirmedOrigin is not null;
            };

        using var request = Message.From("old-request");
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 201),
                target.Status().LifecycleGeneration,
                StagedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [request],
                out var operation,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => staging.Requests.Count == 1);
        Assert.Equal(sourceRid, Assert.Single(staging.Requests).SourceNodeRid);
        await harness.OpenTargetAdmissionAsync();
        var completion = await WaitForCompletionAsync(source, operation);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal("reply:old-request", completion.Payload);
        Assert.Equal(CommittedAuthorityGeneration, spot.AuthorityOwnerGeneration);
    }

    [Theory]
    [InlineData(false, "source")]
    [InlineData(false, "other")]
    [InlineData(false, "restarted")]
    [InlineData(false, "expired")]
    [InlineData(false, "older")]
    [InlineData(false, "other-move")]
    [InlineData(true, "source")]
    [InlineData(true, "other")]
    [InlineData(true, "restarted")]
    [InlineData(true, "expired")]
    [InlineData(true, "older")]
    [InlineData(true, "other-move")]
    public async Task Previous_owner_ingress_requires_the_live_relocation_source(
        bool staged,
        string sender
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        const int capacity = 4;
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, capacity, 1, capacity),
            jobMemoryLimitBytes: 65536
        );
        await using var target = new ZLinkManagedMeshNode(
            context,
            MeshName,
            applicationJobQueue: queue
        );
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var sourceGeneration = source.Status().LifecycleGeneration;
        var targetGeneration = target.Status().LifecycleGeneration;
        var origin = new ZLinkRelocationOrigin(
            sender == "other" ? RoutingId.From("other") : sourceRid,
            sender == "restarted" ? sourceGeneration ^ (1UL << 63) : sourceGeneration,
            StagedAuthorityGeneration,
            CommittedAuthorityGeneration,
            sender == "expired"
                ? TimeSpan.Zero
                : Stopwatch.GetElapsedTime(0) + TimeSpan.FromMinutes(1)
        );
        spot.InstallAuthority(origin with { CommittedOwner = StagedAuthorityGeneration });
        staging.OnConfirmLookup = ingress =>
        {
            if (!staged)
                return null;
            return () =>
            {
                if (
                    origin.Accepts(
                        ingress.SourceNodeRid,
                        ingress.SourceNodeGeneration,
                        ingress.AuthorityOwnerGeneration
                    )
                )
                    ingress.ConfirmedOrigin = origin;
                return Task.FromResult(ingress.ConfirmedOrigin is not null);
            };
        };

        var observedOwner = sender switch
        {
            "older" => StagedAuthorityGeneration - 1,
            "other-move" => StagedAuthorityGeneration - 4,
            _ => StagedAuthorityGeneration,
        };
        using var send = Message.From("old-send");
        MeshOperationId operation;
        // Relocation flow §4.4. Release the records after commit, before or after publication.
        using (queue.CountHeld(ZLinkApplicationJobOrigin.Remote, 65536))
        {
            await source.MessageFollowSendToSpotAsync(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 101),
                targetGeneration,
                observedOwner,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                [send],
                metadata: default,
                CancellationToken.None
            );
            operation = Request(observedOwner);
            await WaitUntilAsync(() => queue.GetStatus().CapacityWaiters > 0);
            Assert.Empty(staging.Confirmations);
            Assert.Equal(0, harness.QueuedCount);
            if (!staged)
                spot.InstallAuthority(origin);
        }

        var accepted = sender == "source";
        if (accepted)
            await WaitUntilAsync(() => harness.QueuedCount == 2);
        else
        {
            var rejected = await WaitForCompletionAsync(source, operation);
            Assert.Equal((int)RequestResult.Conflict, rejected.TerminalResult);
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotGenerationStale, rejected.FailureErrno);
        }
        MeshOperationId duplicate = default;
        if (staged)
        {
            await WaitUntilAsync(() => staging.Requests.Count == 2);
            await WaitUntilAsync(() => staging.Confirmations.Count == 2);
            Assert.All(
                staging.Requests,
                item =>
                {
                    Assert.Equal(sourceRid, item.SourceNodeRid);
                    Assert.Equal(sourceGeneration, item.SourceNodeGeneration);
                }
            );
            if (accepted)
            {
                Assert.Equal(0, harness.ExecutedCount);
                duplicate = Request(observedOwner);
                await WaitUntilAsync(() => staging.Requests.Count == 3);
            }
            spot.InstallAuthority(origin);
        }
        MeshOperationId marker = default;
        if (accepted)
        {
            if (!staged)
                duplicate = Request(CommittedAuthorityGeneration);
            marker = Request(CommittedAuthorityGeneration, 103);
            await WaitUntilAsync(() => harness.QueuedCount >= 3);
        }
        await harness.OpenTargetAdmissionAsync();
        if (accepted)
        {
            var first = false;
            var barrier = false;
            var completionCounts = new Dictionary<MeshOperationId, int>();
            await WaitForCompletionAsync(
                source,
                operation,
                (record, payload) =>
                {
                    completionCounts.TryGetValue(record.OperationId, out var count);
                    completionCounts[record.OperationId] = count + 1;
                    if (record.OperationId == operation)
                    {
                        Assert.False(first);
                        Assert.Equal((int)RequestResult.Ok, record.TerminalResult);
                        Assert.Equal("reply:old-request", payload);
                        first = true;
                    }
                    if (record.OperationId == marker)
                    {
                        Assert.Equal((int)RequestResult.Ok, record.TerminalResult);
                        Assert.Equal("reply:marker", payload);
                        barrier = true;
                    }
                    return first && barrier;
                }
            );
            await WaitUntilAsync(() => source.Status().PendingInfrastructureMessages == 0);
            Assert.Equal(1, completionCounts[operation]);
            Assert.Equal(1, completionCounts[marker]);
            Assert.Equal(0, completionCounts.GetValueOrDefault(duplicate));
            using var repeated = Message.From("old-send");
            await source.MessageFollowSendToSpotAsync(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 101),
                targetGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                [repeated],
                metadata: default,
                CancellationToken.None
            );
            source.ObserveSpotAuthority(
                targetRid,
                spot.SpotId,
                SpotGeneration - 1,
                targetGeneration,
                StagedAuthorityGeneration - 1,
                OwnerLeaseGeneration
            );
            using var direct = Message.From("earlier");
            Assert.Equal(
                SubmitResult.Ok,
                source.SendToSpot(
                    sourceRid.ToHex(),
                    targetRid,
                    spot.SpotId,
                    SpotGeneration - 1,
                    [direct],
                    SendFlags.None,
                    metadata: default
                )
            );
            await WaitUntilAsync(() => harness.Executed.Contains("earlier"));
            source.ObserveSpotAuthority(
                targetRid,
                spot.SpotId,
                SpotGeneration,
                targetGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration
            );
            spot.InstallAuthority(origin with { FollowUntil = Stopwatch.GetElapsedTime(0) });
        }
        using var probe = Message.From("current");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [probe],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.Executed.Contains("current"));
        var expected = accepted
            ? new[] { "saved-work", "old-send", "old-request", "marker", "earlier", "current" }
            : new[] { "saved-work", "current" };
        Assert.Equal(expected, harness.Executed);
        if (accepted)
            Assert.NotNull(spot.RelocationOrigin);
        spot.Dispose();
        Assert.Null(spot.RelocationOrigin);

        MeshOperationId Request(ulong owner, ulong idLow = 101)
        {
            using var payload = Message.From(idLow == 101 ? "old-request" : "marker");
            Assert.Equal(
                SubmitResult.Ok,
                source.MessageFollowRequestToSpot(
                    sourceRid.ToHex(),
                    targetRid,
                    spot.SpotId,
                    SpotGeneration,
                    new MeshOperationId(45, idLow),
                    targetGeneration,
                    owner,
                    OwnerLeaseGeneration,
                    messageFollowHopCount: 1,
                    deadlineUnixMs: FutureDeadlineUnixMs(),
                    [payload],
                    out var id,
                    TimeSpan.FromSeconds(5),
                    SendFlags.None,
                    metadata: default
                )
            );
            return id;
        }
    }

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
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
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
            new MeshOperationId(41, 101),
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
                new MeshOperationId(41, 102),
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        await WaitUntilAsync(() => staging.Requests.Count == 3);
        foreach (var request in staging.Requests)
        {
            Assert.Equal(ZLinkPlacementObjectKind.UserSpot, request.ObjectKind);
            Assert.Equal(spot.SpotId, request.SpotId);
            Assert.Equal(SpotGeneration, request.SpotGeneration);
            Assert.Equal(targetNodeGeneration, request.NodeGeneration);
            Assert.Equal(CommittedAuthorityGeneration, request.AuthorityOwnerGeneration);
            Assert.Equal(OwnerLeaseGeneration, request.OwnerLeaseGeneration);
        }

        await harness.AssertNoExecutionAsync(expectedQueuedCount: 0);

        staging.Complete(accepted: true);
        await WaitUntilAsync(() => harness.QueuedCount == 3);
        await harness.AssertNoExecutionAsync(expectedQueuedCount: 3);

        await harness.OpenTargetAdmissionAsync();
        await WaitUntilAsync(() => harness.ExecutedCount == 4);

        var completion = await WaitForCompletionAsync(source, transportRequestOp);
        Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
        Assert.Equal(0, completion.FailureErrno);
        Assert.Equal("reply:follow-request", completion.Payload);

        var executed = harness.Executed;
        Assert.Equal("saved-work", executed[0]);
        Assert.Equal(
            new[]
            {
                (MeshRecordKind.SpotSend, (byte)0, "direct-send"),
                (MeshRecordKind.SpotRequest, (byte)1, "follow-request"),
                (MeshRecordKind.SpotSend, (byte)1, "follow-send"),
            },
            harness
                .ExecutedRoutes.OrderBy(item => item.Payload, StringComparer.Ordinal)
                .Select(item => (item.Kind, item.HopCount, item.Payload))
                .ToArray()
        );
        Assert.True(
            harness.ExecutedRoutes[0].HopCount == 1 && harness.ExecutedRoutes[1].HopCount == 1,
            "Message Follow records should precede direct ingress when queued behind the target seal."
        );

        // Drain a subsequent message on the same Spot to rule out late duplicates.
        spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        using var followUp = Message.From("after-confirm");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [followUp],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.ExecutedCount == 5);
        Assert.Equal("after-confirm", harness.Executed[4]);
        Assert.Equal(5, harness.ExecutedCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Remote_staged_user_spot_abort_rejects_request_and_discards_one_way_sends(
        bool stalled
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName)
        {
            DefaultRequestTimeout = stalled
                ? TimeSpan.FromMilliseconds(150)
                : TimeSpan.FromSeconds(30),
        };
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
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
                deadlineUnixMs: stalled ? 0UL : FutureDeadlineUnixMs(),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        await WaitUntilAsync(() => staging.Requests.Count == 3);
        await harness.AssertNoExecutionAsync(expectedQueuedCount: 0);

        if (!stalled)
            staging.Complete(accepted: false);

        (int TerminalResult, int FailureErrno, string Payload) completion;
        try
        {
            completion = await WaitForCompletionAsync(source, transportRequestOp)
                .WaitAsync(TimeSpan.FromSeconds(3));
            if (stalled)
            {
                // The transport can time out before the last Store read is canceled.
                // Keep the decision pending until every read observes cancellation.
                await WaitUntilAsync(() =>
                    staging.Reads.All(token => token.IsCancellationRequested)
                );
                Assert.Equal(3, staging.Reads.Count);
                Assert.All(staging.Reads, token => Assert.True(token.IsCancellationRequested));
            }
        }
        finally
        {
            staging.Complete(accepted: false);
        }
        Assert.Equal(
            (int)(stalled ? RequestResult.TimedOut : RequestResult.Conflict),
            completion.TerminalResult
        );
        if (!stalled)
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotGenerationStale, completion.FailureErrno);
        Assert.Equal(string.Empty, completion.Payload);
        await drops.AssertDroppedAsync(2);
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);

        // Publish and process a follow-up message on the same Spot to verify no delayed duplicate arrives.
        spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        await harness.OpenTargetAdmissionAsync();
        using var followUp = Message.From("after-abort");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [followUp],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.ExecutedCount == 2);
        Assert.Equal(new[] { "saved-work", "after-abort" }, harness.Executed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Staged_request_uses_the_header_deadline_before_the_mesh_default(bool queued)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        var clock = new IngressClock();
        await using var target = new ZLinkManagedMeshNode(
            context,
            MeshName,
            deadlineTimeProvider: clock
        )
        {
            DefaultRequestTimeout = TimeSpan.FromSeconds(30),
        };
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        var reads = 0;
        var decision = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        staging.OnConfirmLookup = _ =>
            () =>
            {
                Interlocked.Increment(ref reads);
                return decision.Task;
            };
        if (queued)
        {
            using var blocker = Message.From("blocker");
            Assert.Equal(
                SubmitResult.Ok,
                source.SendToSpot(
                    sourceRid.ToHex(),
                    targetRid,
                    spot.SpotId,
                    SpotGeneration,
                    [blocker],
                    SendFlags.None,
                    metadata: default
                )
            );
            await WaitUntilAsync(() => Volatile.Read(ref reads) == 1);
        }

        using var followRequest = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "channel",
                "follow-request",
                "application/json",
                "correlation",
                clock.GetUtcNow().AddSeconds(2),
                null,
                null,
                null
            )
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
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [followRequest],
                out var transportRequestOp,
                TimeSpan.FromSeconds(10),
                SendFlags.None,
                metadata: default
            )
        );

        try
        {
            if (queued)
            {
                await WaitUntilAsync(() => staging.Requests.Count == 2);
                clock.Advance(TimeSpan.FromSeconds(3));
                decision.SetResult(false);
            }
            var completion = await WaitForCompletionAsync(source, transportRequestOp)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal((int)RequestResult.TimedOut, completion.TerminalResult);
            Assert.Equal(1, Volatile.Read(ref reads));
            if (queued)
                await drops.AssertDroppedAsync(1);
            else
                Assert.True(Assert.Single(staging.Reads).IsCancellationRequested);
            drops.AssertNoRequestDrops();
            Assert.Equal(0, harness.QueuedCount);
            Assert.Equal(0, harness.ExecutedCount);
        }
        finally
        {
            decision.TrySetResult(false);
        }
    }

    [Fact]
    public async Task Remote_staged_user_spot_failed_store_read_reports_the_discarded_send()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        staging.OnConfirmLookup = _ =>
            () => Task.FromException<bool>(new IOException("Store unavailable"));
        using var payload = Message.From("store-error");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [payload],
                SendFlags.None,
                metadata: default
            )
        );
        await drops.AssertDroppedAsync(1);
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);
    }

    [Fact]
    public async Task Remote_staged_user_spot_request_store_read_failure_is_unavailable_and_reported()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        staging.OnConfirmLookup = _ =>
            () => Task.FromException<bool>(new IOException("Store unavailable"));
        using var payload = Message.From("store-error-request");
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 501),
                target.Status().LifecycleGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [payload],
                out var operation,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        var completion = await WaitForCompletionAsync(source, operation);
        Assert.Equal((int)RequestResult.InternalError, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, completion.FailureErrno);
        var publicError = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(
                (RequestResult)completion.TerminalResult,
                completion.FailureErrno,
                "User Spot request"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, publicError.Kind);
        await drops.AssertRequestReportedAsync();
        drops.AssertNoRequestDrops();
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);
    }

    [Fact]
    public async Task Local_staged_user_spot_request_store_read_failure_is_unavailable_and_reported()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(node);
        var (nodeRid, spot, staging) = StartLocalStagedNode(node);
        await using var harness = await SpotDispatchHarness.CreateAsync(node, spot);
        staging.OnConfirmLookup = _ =>
            () => Task.FromException<bool>(new IOException("Store unavailable"));
        using var payload = Message.From("store-error-request");

        var error = await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() =>
            node.RequestToSpotDirectAsync(
                    nodeRid.ToHex(),
                    nodeRid,
                    spot.SpotId,
                    SpotGeneration,
                    [payload],
                    SendFlags.None,
                    metadata: default,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
                .AsTask()
        );
        Assert.Equal(RequestResult.InternalError, error.Result);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, error.FailureErrno);
        var publicError = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(
                error.Result,
                error.FailureErrno,
                "User Spot request"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, publicError.Kind);
        await drops.AssertRequestReportedAsync();
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);
    }

    [Fact]
    public async Task Local_staged_user_spot_request_store_read_timeout_is_reported_without_drop_metric()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(node);
        var (nodeRid, spot, staging) = StartLocalStagedNode(node);
        await using var harness = await SpotDispatchHarness.CreateAsync(node, spot);
        staging.OnConfirmLookup = _ =>
            () => Task.FromException<bool>(new TimeoutException("Store read timed out"));
        using var payload = Message.From("store-timeout-request");

        var error = await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() =>
            node.RequestToSpotDirectAsync(
                    nodeRid.ToHex(),
                    nodeRid,
                    spot.SpotId,
                    SpotGeneration,
                    [payload],
                    SendFlags.None,
                    metadata: default,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None
                )
                .AsTask()
        );
        Assert.Equal(RequestResult.TimedOut, error.Result);
        Assert.Equal(0, error.FailureErrno);
        var publicError = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(
                error.Result,
                error.FailureErrno,
                "User Spot request"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, publicError.Kind);
        await drops.AssertRequestReportedAsync();
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);
    }

    [Fact]
    public async Task Remote_staged_user_spot_request_store_read_timeout_is_reported_without_drop_metric()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        staging.OnConfirmLookup = _ =>
            () => Task.FromException<bool>(new TimeoutException("Store read timed out"));
        using var payload = Message.From("store-timeout-request");
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(45, 502),
                target.Status().LifecycleGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [payload],
                out var operation,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );
        var completion = await WaitForCompletionAsync(source, operation);
        Assert.Equal((int)RequestResult.TimedOut, completion.TerminalResult);
        Assert.Equal(0, completion.FailureErrno);
        var publicError = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(
                (RequestResult)completion.TerminalResult,
                completion.FailureErrno,
                "User Spot request"
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, publicError.Kind);
        await drops.AssertRequestReportedAsync();
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);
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
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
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
                deadlineUnixMs: FutureDeadlineUnixMs(),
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
        Assert.Equal(2, staging.Requests.Count);
        Assert.All(
            staging.Requests,
            request => Assert.Equal(SpotGeneration - 1, request.SpotGeneration)
        );

        spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        await harness.OpenTargetAdmissionAsync();
        using var validProbe = Message.From("valid-after-stale");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [validProbe],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.ExecutedCount == 2);
        Assert.Equal(new[] { "saved-work", "valid-after-stale" }, harness.Executed);
    }

    [Fact]
    public async Task Local_staged_user_spot_confirms_and_aborts_send_and_message_follow_operations()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var (nodeRid, spot, staging) = StartLocalStagedNode(node);
        await using var harness = await SpotDispatchHarness.CreateAsync(node, spot);
        var nodeGeneration = node.Status().LifecycleGeneration;

        try
        {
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
                    deadlineUnixMs: FutureDeadlineUnixMs(),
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
                    deadlineUnixMs: FutureDeadlineUnixMs(),
                    [invalidHopPart],
                    out _,
                    TimeSpan.FromSeconds(5),
                    SendFlags.None,
                    metadata: default
                )
            );

            using var directSend = Message.From("local-direct-send");
            using var directRequestPart = Message.From("local-direct-request");
            using var followSend = Message.From("local-follow-send");
            using var followRequest = Message.From("local-follow-request");

            ZLinkRequestAdmission? abortAdmission = null;
            var abortDirectRequest = ZLinkRequestAdmission.Run(admission =>
            {
                abortAdmission = admission;
                return node.RequestToSpotDirectAsync(
                    nodeRid.ToHex(),
                    nodeRid,
                    spot.SpotId,
                    SpotGeneration,
                    [directRequestPart],
                    SendFlags.None,
                    metadata: default,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None,
                    requestAdmission: admission
                );
            });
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
            var abortFollowRequestOp = new MeshOperationId(nodeGeneration, 1403);
            var abortFollowCompletionTask = harness.RegisterCompletion(abortFollowRequestOp);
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
                    deadlineUnixMs: FutureDeadlineUnixMs(),
                    [followRequest],
                    abortFollowRequestOp,
                    TimeSpan.FromSeconds(5),
                    SendFlags.None,
                    metadata: default
                )
            );

            await WaitUntilAsync(() =>
                staging.Requests.Count == 4 || abortDirectRequest.Reply.IsCompleted
            );
            if (staging.Requests.Count != 4 && abortDirectRequest.Reply.IsCompleted)
                await abortDirectRequest.Reply;
            Assert.Equal(4, staging.Requests.Count);
            Assert.NotNull(abortAdmission);
            Assert.False(abortAdmission.IsAdmitted);
            Assert.False(abortDirectRequest.Admitted.IsCompleted);
            await harness.AssertNoExecutionAsync(expectedQueuedCount: 0);

            staging.Complete(accepted: false);

            var abortFollowCompletion = await abortFollowCompletionTask.WaitAsync(
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal((int)RequestResult.NotFound, abortFollowCompletion.TerminalResult);
            Assert.Equal(0, abortFollowCompletion.FailureErrno);

            var abortDirectError = await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() =>
                abortDirectRequest.Reply.AsTask().WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(RequestResult.NotFound, abortDirectError.Result);
            Assert.Equal(0, abortDirectError.FailureErrno);
            Assert.False(abortAdmission.IsAdmitted);
            await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() =>
                abortDirectRequest.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(0, harness.QueuedCount);
            Assert.Equal(0, harness.ExecutedCount);

            // Confirm path: all 4 operations wait behind the seal until admission opens.
            staging.ResetDecision();
            using var confirmSend = Message.From("local-confirm-send");
            using var confirmDirectRequestPart = Message.From("local-confirm-direct-request");
            using var confirmFollowSend = Message.From("local-confirm-follow-send");
            using var confirmFollowRequest = Message.From("local-confirm-follow-request");

            ZLinkRequestAdmission? confirmAdmission = null;
            var confirmDirectRequest = ZLinkRequestAdmission.Run(admission =>
            {
                confirmAdmission = admission;
                return node.RequestToSpotDirectAsync(
                    nodeRid.ToHex(),
                    nodeRid,
                    spot.SpotId,
                    SpotGeneration,
                    [confirmDirectRequestPart],
                    SendFlags.None,
                    metadata: default,
                    TimeSpan.FromSeconds(5),
                    CancellationToken.None,
                    requestAdmission: admission
                );
            });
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
            var confirmFollowRequestOp = new MeshOperationId(nodeGeneration, 1405);
            var confirmFollowCompletionTask = harness.RegisterCompletion(confirmFollowRequestOp);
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
                    deadlineUnixMs: FutureDeadlineUnixMs(),
                    [confirmFollowRequest],
                    confirmFollowRequestOp,
                    TimeSpan.FromSeconds(5),
                    SendFlags.None,
                    metadata: default
                )
            );

            await WaitUntilAsync(() =>
                staging.Requests.Count == 8 || confirmDirectRequest.Reply.IsCompleted
            );
            if (staging.Requests.Count != 8 && confirmDirectRequest.Reply.IsCompleted)
                await confirmDirectRequest.Reply;
            Assert.Equal(8, staging.Requests.Count);
            Assert.NotNull(confirmAdmission);
            Assert.False(confirmAdmission.IsAdmitted);
            Assert.False(confirmDirectRequest.Admitted.IsCompleted);
            await harness.AssertNoExecutionAsync(expectedQueuedCount: 0);

            staging.Complete(accepted: true);
            await WaitUntilAsync(() => harness.QueuedCount == 4);
            Assert.True(confirmAdmission.IsAdmitted);
            await confirmDirectRequest.Admitted.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            await harness.AssertNoExecutionAsync(expectedQueuedCount: 4);

            await harness.OpenTargetAdmissionAsync();
            await WaitUntilAsync(() => harness.ExecutedCount == 5);

            using var confirmDirectReply = await confirmDirectRequest
                .Reply.AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(
                "reply:local-confirm-direct-request",
                ReadPartsText(confirmDirectReply.Parts)
            );
            var confirmFollowCompletion = await confirmFollowCompletionTask.WaitAsync(
                TimeSpan.FromSeconds(5)
            );
            Assert.Equal((int)RequestResult.Ok, confirmFollowCompletion.TerminalResult);
            Assert.Equal("reply:local-confirm-follow-request", confirmFollowCompletion.Payload);
            Assert.Equal("saved-work", harness.Executed[0]);
            Assert.Equal(
                new[]
                {
                    (MeshRecordKind.SpotRequest, (byte)0, "local-confirm-direct-request"),
                    (MeshRecordKind.SpotRequest, (byte)1, "local-confirm-follow-request"),
                    (MeshRecordKind.SpotSend, (byte)1, "local-confirm-follow-send"),
                    (MeshRecordKind.SpotSend, (byte)0, "local-confirm-send"),
                },
                harness
                    .ExecutedRoutes.OrderBy(item => item.Payload, StringComparer.Ordinal)
                    .Select(item => (item.Kind, item.HopCount, item.Payload))
                    .ToArray()
            );

            spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
            using var followUp = Message.From("local-after-confirm");
            Assert.Equal(
                SubmitResult.Ok,
                node.SendToSpot(
                    nodeRid.ToHex(),
                    nodeRid,
                    spot.SpotId,
                    SpotGeneration,
                    [followUp],
                    SendFlags.None,
                    metadata: default
                )
            );
            await WaitUntilAsync(() => harness.ExecutedCount == 6);
            Assert.Equal("local-after-confirm", harness.Executed[5]);
            Assert.Equal(6, harness.ExecutedCount);
        }
        finally
        {
            staging.Complete(accepted: false);
        }
    }

    [Theory]
    [InlineData("direct-send")]
    [InlineData("follow-send")]
    [InlineData("follow-request")]
    public async Task Remote_staged_user_spot_rechecks_published_target_when_confirm_returns_false(
        string messageKind
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decision = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        staging.OnConfirmLookup = _ =>
            () =>
            {
                entered.TrySetResult();
                return decision.Task;
            };

        MeshOperationId requestOp = default;
        var expectedPayload = $"recheck-{messageKind}";
        using var payload = Message.From(expectedPayload);
        switch (messageKind)
        {
            case "direct-send":
                Assert.Equal(
                    SubmitResult.Ok,
                    source.SendToSpot(
                        sourceRid.ToHex(),
                        targetRid,
                        spot.SpotId,
                        SpotGeneration,
                        [payload],
                        SendFlags.None,
                        metadata: default
                    )
                );
                break;
            case "follow-send":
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
                    [payload],
                    metadata: default,
                    CancellationToken.None
                );
                break;
            case "follow-request":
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
                        deadlineUnixMs: FutureDeadlineUnixMs(),
                        [payload],
                        out requestOp,
                        TimeSpan.FromSeconds(5),
                        SendFlags.None,
                        metadata: default
                    )
                );
                break;
            default:
                throw new InvalidOperationException($"Unknown message kind '{messageKind}'.");
        }

        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await harness.AssertNoExecutionAsync(expectedQueuedCount: 0);

        // Publish the same Spot instance, then return false from confirm so IsPublishedTarget executes.
        spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        decision.TrySetResult(false);

        await WaitUntilAsync(() => harness.QueuedCount == 1);
        await harness.OpenTargetAdmissionAsync();
        await WaitUntilAsync(() => harness.ExecutedCount == 2);

        Assert.Equal(new[] { "saved-work", expectedPayload }, harness.Executed);
        if (messageKind == "follow-request")
        {
            var completion = await WaitForCompletionAsync(source, requestOp);
            Assert.Equal((int)RequestResult.Ok, completion.TerminalResult);
            Assert.Equal($"reply:{expectedPayload}", completion.Payload);
        }

        using var followUp = Message.From("after-recheck");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [followUp],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.ExecutedCount == 3);
        Assert.Equal("after-recheck", harness.Executed[2]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Direct_spot_request_belongs_to_the_admitted_instance(bool local)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        RoutingId sourceRid;
        RoutingId targetRid;
        ZLinkManagedSpot spot;
        if (local)
        {
            (targetRid, spot, _) = StartLocalStagedNode(target);
            sourceRid = targetRid;
        }
        else
            (sourceRid, targetRid, spot, _) = await StartPairWithStagedUserSpotAsync(
                source,
                target
            );

        spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        using var payload = Message.From("direct-request");
        var request = (local ? target : source)
            .RequestToSpotDirectAsync(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [payload],
                SendFlags.None,
                metadata: default,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
            .AsTask();
        var key = MeshMailboxKey.ForSpot(spot, MeshReadyDomains.Application);
        await WaitUntilAsync(() =>
            target._ownedMailboxes.TryGetValue(key, out var mailbox) && mailbox.Count == 1
        );
        spot.Dispose();
        using var replacement = (ZLinkManagedSpot)
            target.GetOrCreateReservedSpot(
                spot.SpotId,
                SpotGeneration,
                CommittedAuthorityGeneration,
                out var created
            );
        Assert.True(created);
        await using var harness = await SpotDispatchHarness.CreateAsync(target, replacement);
        var failure = await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() => request);
        Assert.Equal(RequestResult.InternalError, failure.Result);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, failure.FailureErrno);
        await harness.AssertNoExecutionAsync();
    }

    [Theory]
    [InlineData("replaced-direct-send")]
    [InlineData("replaced-follow-request")]
    [InlineData("stale-follow-send")]
    [InlineData("stale-follow-request")]
    public async Task Remote_staged_user_spot_recheck_rejects_replaced_object_and_stale_message_follow_generation(
        string scenario
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decision = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        // Always return a real confirm delegate so the node runs confirm() == false -> IsPublishedTarget().
        staging.OnConfirmLookup = _ =>
            () =>
            {
                entered.TrySetResult();
                return decision.Task;
            };

        MeshOperationId requestOp = default;
        var payloadText = $"rejected-{scenario}";
        using var payload = Message.From(payloadText);
        switch (scenario)
        {
            case "replaced-direct-send":
                Assert.Equal(
                    SubmitResult.Ok,
                    source.SendToSpot(
                        sourceRid.ToHex(),
                        targetRid,
                        spot.SpotId,
                        SpotGeneration,
                        [payload],
                        SendFlags.None,
                        metadata: default
                    )
                );
                break;
            case "replaced-follow-request":
                Assert.Equal(
                    SubmitResult.Ok,
                    source.MessageFollowRequestToSpot(
                        sourceRid.ToHex(),
                        targetRid,
                        spot.SpotId,
                        SpotGeneration,
                        new MeshOperationId(46, 601),
                        targetNodeGeneration,
                        CommittedAuthorityGeneration,
                        OwnerLeaseGeneration,
                        messageFollowHopCount: 1,
                        deadlineUnixMs: FutureDeadlineUnixMs(),
                        [payload],
                        out requestOp,
                        TimeSpan.FromSeconds(5),
                        SendFlags.None,
                        metadata: default
                    )
                );
                break;
            case "stale-follow-send":
                await source.MessageFollowSendToSpotAsync(
                    sourceRid.ToHex(),
                    targetRid,
                    spot.SpotId,
                    SpotGeneration - 1,
                    new MeshOperationId(46, 602),
                    targetNodeGeneration,
                    CommittedAuthorityGeneration,
                    OwnerLeaseGeneration,
                    messageFollowHopCount: 1,
                    [payload],
                    metadata: default,
                    CancellationToken.None
                );
                break;
            case "stale-follow-request":
                Assert.Equal(
                    SubmitResult.Ok,
                    source.MessageFollowRequestToSpot(
                        sourceRid.ToHex(),
                        targetRid,
                        spot.SpotId,
                        SpotGeneration - 1,
                        new MeshOperationId(46, 603),
                        targetNodeGeneration,
                        CommittedAuthorityGeneration,
                        OwnerLeaseGeneration,
                        messageFollowHopCount: 1,
                        deadlineUnixMs: FutureDeadlineUnixMs(),
                        [payload],
                        out requestOp,
                        TimeSpan.FromSeconds(5),
                        SendFlags.None,
                        metadata: default
                    )
                );
                break;
            default:
                throw new InvalidOperationException($"Unknown scenario '{scenario}'.");
        }

        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        if (scenario.StartsWith("replaced-", StringComparison.Ordinal))
        {
            // Keep the staged spot active while replacing the catalog entry with a different instance.
            target.ReleaseSpot(spot);
            var replacement = (ZLinkManagedSpot)
                target.GetOrCreateReservedSpot(
                    spot.SpotId,
                    SpotGeneration,
                    CommittedAuthorityGeneration,
                    out var created
                );
            Assert.True(created);
            Assert.False(ReferenceEquals(spot, replacement));
            harness.RegisterReplacement(replacement);
        }
        else
        {
            spot.AuthorityOwnerGeneration = CommittedAuthorityGeneration;
        }

        decision.TrySetResult(false);

        if (requestOp != default)
        {
            var completion = await WaitForCompletionAsync(source, requestOp);
            Assert.Equal((int)RequestResult.Conflict, completion.TerminalResult);
            Assert.Equal((int)Pb.FrameworkErrorCode.SpotGenerationStale, completion.FailureErrno);
        }

        await harness.OpenTargetAdmissionAsync();
        await WaitUntilAsync(() => harness.ExecutedCount == 1);
        Assert.Equal(new[] { "saved-work" }, harness.Executed);
        using var validProbe = Message.From("valid-after-control");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [validProbe],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => harness.ExecutedCount == 2);
        Assert.Equal(new[] { "saved-work", "valid-after-control" }, harness.Executed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Selected_source_route_after_commit_runs_once_at_target(bool request)
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartRelocatableUserSpotHostAsync(
            relocationStore: roots,
            preserveState: true
        );
        var spotRef = (
            await source
                .Manager.Create(RelocatableUserSpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async(CancellationToken.None)
        ).Spot;
        var spotId = spotRef.SpotId;
        await using var target = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            separateStore: true,
            preserveState: true
        );
        await using var caller = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            clientOnly: true
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await source.WaitForPeerAsync(target, deadline.Token);
        await caller.WaitForPeerAsync(source, deadline.Token);
        await caller.WaitForPeerAsync(target, deadline.Token);

        var sourceTracker = source.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        var targetTracker = target.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        var sourceRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var state = ((ZLinkBackendSpotNodeWrapper)sourceRuntime.Node).Pump.RegisterSpot(spotId);
        var dispatch = state.DispatchHandler;
        Assert.NotNull(dispatch);
        var selected = new TaskCompletionSource<ZLinkBackendSpotDispatchInfo>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        state.DispatchHandler = info =>
        {
            if (
                info.Event != ZLinkBackendSpotDispatchEvent.RouteReadable
                || !state.Routes.TryDequeue(out var route)
            )
                return dispatch(info);
            state.DispatchHandler = dispatch;
            selected.SetResult(info with { RoutedMessages = [route] });
            return (ValueTask.CompletedTask, null);
        };

        var client = caller.Provider.GetRequiredService<IZLinkSpotClient>();
        var reply = request
            ? client
                .RequestToSpot(spotId, new RelocatableUserSpotRequest("selected"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<RelocatableUserSpotMessage>(deadline.Token)
                .AsTask()
            : null;
        if (!request)
            await client.SendToSpot(spotId, new RelocatableUserSpotMessage("selected")).Async();
        var pending = await selected.Task.WaitAsync(deadline.Token);
        var relocation = sourceRuntime
            .Catalog.TryRelocateForRetireAsync(
                new ZLinkRelocationTargetSelection(
                    ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    target.Runtime.Registration.ApplicationVersion
                ),
                ZLinkSpotRelocationPhase.Aggregates,
                deadline.Token
            )
            .AsTask();

        var result = await relocation.WaitAsync(deadline.Token);
        Assert.True(result.Completed, result.ToString());
        Assert.Equal(1UL, result.CommittedUnitCount);
        await dispatch(pending).Completion;
        if (reply is not null)
            Assert.Equal("selected", (await reply.WaitAsync(deadline.Token)).Marker);
        await WaitUntilAsync(() => !targetTracker.Executed.IsEmpty);
        Assert.Equal(new[] { "selected" }, targetTracker.Executed);
        Assert.Empty(sourceTracker.Executed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Relocated_user_spot_holds_confirmed_ingress_behind_saved_work_until_admission_opens(
        bool throwOnInitialize
    )
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartRelocatableUserSpotHostAsync(
            relocationStore: roots,
            preserveState: true
        );
        var spotRef = (
            await source
                .Manager.Create(RelocatableUserSpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async(CancellationToken.None)
        ).Spot;
        var spotId = spotRef.SpotId;
        await using var target = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            separateStore: true,
            preserveState: true
        );
        await using var caller = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            clientOnly: true
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await source.WaitForPeerAsync(target, deadline.Token);
        await caller.WaitForPeerAsync(source, deadline.Token);
        await caller.WaitForPeerAsync(target, deadline.Token);

        var sourceTracker = source.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        var targetTracker = target.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        sourceTracker.HoldNextSend = true;
        var callerClient = caller.Provider.GetRequiredService<IZLinkSpotClient>();
        await callerClient.SendToSpot(spotId, new RelocatableUserSpotMessage("blocker")).Async();
        var activation = await sourceTracker.SendEntered.Task.WaitAsync(deadline.Token);
        await callerClient.SendToSpot(spotId, new RelocatableUserSpotMessage("saved-work")).Async();
        // The send returns at transport submission. Seal only after both turns are accepted.
        await WaitUntilAsync(() => activation._serial.PendingApplicationCount == 2);

        var targetNode = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        target.Store.HoldAfterPut = true;
        target.Store.HoldAfterAggregateCommitForOwner = targetNode.RoutingId;
        target.Store.HoldNextPutFor = spotId;
        targetTracker.HoldInitialize = true;
        var failures = new ConcurrentQueue<Exception>();
        target.Runtime.ErrorSink.UnhandledCallbackException += failures.Enqueue;
        targetTracker.InitializationFailure = throwOnInitialize
            ? new InvalidOperationException()
            : null;

        var sourceRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var relocation = sourceRuntime
            .Catalog.TryRelocateForRetireAsync(
                new ZLinkRelocationTargetSelection(
                    ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    target.Runtime.Registration.ApplicationVersion
                ),
                ZLinkSpotRelocationPhase.Aggregates,
                deadline.Token
            )
            .AsTask();

        await WaitUntilAsync(() => activation._serial.HasRelocationBarrier);
        await callerClient.SendToSpot(spotId, new RelocatableUserSpotMessage("relay")).Async();
        await WaitUntilAsync(() => activation._serial.PendingApplicationCount == 3);
        sourceTracker.ReleaseSend.TrySetResult();

        await target.Store.PutHeld.Task.WaitAsync(deadline.Token);
        Assert.Equal(0, targetTracker.Initializations);
        var committed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await source
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var committedRoute = new ZLinkSpotHandleSnapshot(
            SpotCloseHost.MeshName,
            committed.Allocation.Descriptor.Rid,
            spotId,
            committed.ObjectGeneration,
            ZLinkSpotKind.User,
            committed.AuthorityOwnerGeneration,
            committed.Allocation.DescriptorLifecycleGeneration,
            checked((ulong)committed.OwnerLeaseGeneration),
            committed.OwnerId,
            committed.StoreVersion
        );
        var handle = new ZLinkResolvedSpotHandle(
            committedRoute,
            1,
            _ => throw new InvalidOperationException("Use the committed route directly.")
        );

        var commitGapConfirmed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.Store.AfterRead = (key, result) =>
        {
            if (IsAuthorityKey(key, spotId) && result is ZLinkStoreReadResult.Found)
                commitGapConfirmed.TrySetResult();
            return Task.CompletedTask;
        };

        // Store commit is already visible while target native authority and admission are unpublished.
        await new ZLinkRouteSpotSendCall<RelocatableUserSpotMessage>(
            caller.Runtime,
            handle,
            new("during-commit-gap"),
            instanceSpotType: null
        ).Async();
        await commitGapConfirmed.Task.WaitAsync(deadline.Token);
        Assert.Empty(targetTracker.Executed);

        target.Store.AfterRead = null;
        target.Store.ReleasePut.TrySetResult();
        await targetTracker.InitializeEntered.Task.WaitAsync(deadline.Token);

        var targetRetire =
            target.Runtime.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
        var stagedTarget = Assert.Single(targetRetire.ActiveStages);
        var targetState = ((ZLinkBackendSpotNodeWrapper)targetNode).Pump.RegisterSpot(spotId);
        await WaitUntilAsync(() => targetState.Routes.Count == 1);

        // Saved work and later arrivals wait for initialization and publication.
        Assert.NotEqual(
            committed.AuthorityOwnerGeneration,
            targetState.Target!.AuthorityOwnerGeneration
        );
        await new ZLinkRouteSpotSendCall<RelocatableUserSpotMessage>(
            caller.Runtime,
            handle,
            new("during-initialize"),
            instanceSpotType: null
        ).Async();
        await WaitUntilAsync(() => targetState.Routes.Count == 2);
        Assert.Equal(2, stagedTarget.Spot.Activation._serial.PendingApplicationCount);
        Assert.Equal(2, targetState.Routes.Count);
        Assert.Empty(targetTracker.Executed);

        targetTracker.ReleaseInitialize.TrySetResult();
        var result = await relocation.WaitAsync(deadline.Token);
        Assert.True(result.Completed, result.ToString());
        Assert.Equal(1UL, result.CommittedUnitCount);

        await new ZLinkRouteSpotSendCall<RelocatableUserSpotMessage>(
            caller.Runtime,
            handle,
            new("post-open")
        ).Async();
        await WaitUntilAsync(() => targetTracker.Executed.Contains("post-open"));
        Assert.Equal(
            new[] { "saved-work", "relay", "during-commit-gap", "during-initialize", "post-open" },
            targetTracker.Executed
        );
        Assert.Equal(new[] { 42, 42, 42, 42, 42 }, targetTracker.ObservedState);
        Assert.Equal(1, targetTracker.Initializations);
        if (targetTracker.InitializationFailure is { } failure)
            Assert.Single(failures, item => ReferenceEquals(item, failure));
    }

    [Fact]
    public Task Relocated_user_spot_executes_confirmed_ingress_after_initialization_exception() =>
        VerifyTargetIngressAsync(requestDuringInitialize: false, drainBeforeInitialize: false);

    [Fact]
    public Task Relocated_user_spot_executes_queued_ingress_after_initialization_exception() =>
        VerifyTargetIngressAsync(requestDuringInitialize: false, drainBeforeInitialize: true);

    [Fact]
    public Task Relocated_user_spot_retains_the_admitted_target_during_initialization() =>
        VerifyTargetIngressAsync(requestDuringInitialize: true, drainBeforeInitialize: false);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Previous_owner_records_cross_the_store_commit(bool staged)
    {
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartRelocatableUserSpotHostAsync(relocationStore: roots);
        var spotRef = (
            await source
                .Manager.Create(RelocatableUserSpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async(CancellationToken.None)
        ).Spot;
        var spotId = spotRef.SpotId;
        await using var target = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            separateStore: true
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await source.WaitForPeerAsync(target, deadline.Token);
        var targetRuntime =
            target.Runtime.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
        var beforeCommit = new TaskCompletionSource<TargetStage>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var submitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.Store.BeforeAggregateWrite = async () =>
        {
            if (targetRuntime.ActiveStages.SingleOrDefault() is { } prepared)
            {
                beforeCommit.TrySetResult(prepared);
                await submitted.Task.WaitAsync(deadline.Token);
            }
        };
        var targetTracker = target.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        var targetNode = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        target.Store.HoldAfterPut = true;
        target.Store.HoldAfterAggregateCommitForOwner = targetNode.RoutingId;
        target.Store.HoldNextPutFor = spotId;

        var sourceRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var relocation = sourceRuntime
            .Catalog.TryRelocateForRetireAsync(
                new ZLinkRelocationTargetSelection(
                    ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    target.Runtime.Registration.ApplicationVersion
                ),
                ZLinkSpotRelocationPhase.Aggregates,
                deadline.Token
            )
            .AsTask();

        var stage = await beforeCommit.Task.WaitAsync(deadline.Token);
        var route = new ZLinkSpotHandleSnapshot(
            SpotCloseHost.MeshName,
            targetNode.RoutingId,
            spotId,
            stage.SpotParticipant.ObjectGeneration,
            ZLinkSpotKind.User,
            stage.SourceAuthorityOwnerGeneration,
            stage.TargetNodeLifecycleGeneration,
            stage.TargetOwnerLeaseGeneration
        );
        var handle = new ZLinkResolvedSpotHandle(
            route,
            1,
            _ => throw new InvalidOperationException("Use the prepared route directly.")
        );
        var queue = target.Runtime.ApplicationJobQueue!;
        var bytes = checked((long)queue.JobMemoryLimitBytes);
        queue.AddReplyMemory(bytes);
        var sender = source.Runtime;
        try
        {
            await new ZLinkRouteSpotSendCall<RelocatableUserSpotMessage>(
                sender,
                handle,
                new("initializing-send"),
                instanceSpotType: null
            ).Async();
            var requestTask = new ZLinkRouteSpotRequestCall<RelocatableUserSpotRequest>(
                sender,
                handle,
                new RelocatableUserSpotRequest("initializing-request"),
                instanceSpotType: null
            )
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<RelocatableUserSpotMessage>(deadline.Token)
                .AsTask();
            await WaitUntilAsync(() => queue.GetStatus().CapacityWaiters > 0);
            Assert.True(queue.GetStatus().CapacityWaiters > 0);
            Assert.Empty(targetTracker.Executed);
            Assert.False(requestTask.IsCompleted);
            submitted.TrySetResult();
            await target.Store.PutHeld.Task.WaitAsync(deadline.Token);
            var committed = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await source
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            Assert.Equal(targetNode.RoutingId, committed.Allocation.Descriptor.Rid);
            Assert.True(committed.AuthorityOwnerGeneration > route.AuthorityOwnerGeneration);
            Assert.Empty(targetTracker.Executed);
            var confirmed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            if (staged)
            {
                target.Store.AfterRead = (key, result) =>
                {
                    if (IsAuthorityKey(key, spotId) && result is ZLinkStoreReadResult.Found)
                        confirmed.TrySetResult();
                    return Task.CompletedTask;
                };
                queue.ReleaseReplyMemory(bytes);
                bytes = 0;
                await confirmed.Task.WaitAsync(deadline.Token);
                var backend = (ZLinkBackendSpotNodeWrapper)targetNode;
                var state = backend.Pump.RegisterSpot(spotId);
                await WaitUntilAsync(() => state.Routes.Count == 2);
            }
            target.Store.ReleasePut.TrySetResult();
            var result = await relocation.WaitAsync(deadline.Token);
            Assert.True(result.Completed, result.ToString());
            if (!staged)
            {
                await WaitUntilAsync(() => targetRuntime.ActiveStages.Count == 0);
                queue.ReleaseReplyMemory(bytes);
                bytes = 0;
            }
            var reply = await requestTask.WaitAsync(deadline.Token);
            Assert.Equal("initializing-request", reply.Marker);
            await WaitUntilAsync(() => targetTracker.Executed.Count == 2);
            Assert.Equal(
                new[] { "initializing-request", "initializing-send" },
                targetTracker.Executed.OrderBy(static marker => marker, StringComparer.Ordinal)
            );
        }
        finally
        {
            submitted.TrySetResult();
            target.Store.ReleasePut.TrySetResult();
            if (bytes != 0)
                queue.ReleaseReplyMemory(bytes);
        }
    }

    private static async Task VerifyTargetIngressAsync(
        bool requestDuringInitialize,
        bool drainBeforeInitialize
    )
    {
        using var flow = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY")
            is { } flowDirectory
            ? new TestHostMessageFlowListener(
                Path.Combine(flowDirectory, $"spot-ingress-{Guid.NewGuid():N}.flow")
            )
            : null;
        var roots = new SynchronizedRelocationStore();
        await using var source = await StartRelocatableUserSpotHostAsync(relocationStore: roots);
        var spotRef = (
            await source
                .Manager.Create(RelocatableUserSpotType)
                .InMesh(SpotCloseHost.MeshName)
                .Async(CancellationToken.None)
        ).Spot;
        var spotId = spotRef.SpotId;
        await using var target = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            separateStore: true
        );
        await using var caller = await StartRelocatableUserSpotHostAsync(
            source.Store,
            relocationStore: roots,
            clientOnly: true
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await source.WaitForPeerAsync(target, deadline.Token);
        await caller.WaitForPeerAsync(source, deadline.Token);
        await caller.WaitForPeerAsync(target, deadline.Token);

        var targetTracker = target.Provider.GetRequiredService<RelocatableUserSpotTracker>();
        var targetNode = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        target.Store.HoldAfterPut = true;
        target.Store.HoldAfterAggregateCommitForOwner = targetNode.RoutingId;
        target.Store.HoldNextPutFor = spotId;
        targetTracker.HoldInitialize = true;
        targetTracker.InitializationFailure = new InvalidOperationException(
            "Initialization failed."
        );

        var sourceRuntime = source.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var relocation = sourceRuntime
            .Catalog.TryRelocateForRetireAsync(
                new ZLinkRelocationTargetSelection(
                    ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    target.Runtime.Registration.ApplicationVersion
                ),
                ZLinkSpotRelocationPhase.Aggregates,
                deadline.Token
            )
            .AsTask();

        await target.Store.PutHeld.Task.WaitAsync(deadline.Token);
        var committed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await source
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var committedRoute = new ZLinkSpotHandleSnapshot(
            SpotCloseHost.MeshName,
            committed.Allocation.Descriptor.Rid,
            spotId,
            committed.ObjectGeneration,
            ZLinkSpotKind.User,
            committed.AuthorityOwnerGeneration,
            committed.Allocation.DescriptorLifecycleGeneration,
            checked((ulong)committed.OwnerLeaseGeneration),
            committed.OwnerId,
            committed.StoreVersion
        );
        var sender = caller.Runtime;
        var handle = new ZLinkResolvedSpotHandle(
            committedRoute,
            1,
            _ => throw new InvalidOperationException("Use the committed route directly.")
        );

        var confirmReadEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseConfirmRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var confirmReadHeld = 0;
        target.Store.AfterRead = async (key, result) =>
        {
            if (
                IsAuthorityKey(key, spotId)
                && result is ZLinkStoreReadResult.Found
                && Interlocked.CompareExchange(ref confirmReadHeld, 1, 0) == 0
            )
            {
                confirmReadEntered.TrySetResult();
                await releaseConfirmRead.Task.WaitAsync(deadline.Token);
            }
        };

        var backend = (ZLinkBackendSpotNodeWrapper)targetNode;
        var state = backend.Pump.RegisterSpot(spotId);
        var key = MeshMailboxKey.ForSpot(
            Assert.IsType<ZLinkManagedSpot>(state.Target),
            MeshReadyDomains.Application
        );
        async Task SendAsync() =>
            await new ZLinkRouteSpotSendCall<RelocatableUserSpotMessage>(
                sender,
                handle,
                new("initializing-send"),
                instanceSpotType: null
            ).Async();

        async Task EnterInitializeAsync()
        {
            target.Store.ReleasePut.TrySetResult();
            await targetTracker.InitializeEntered.Task.WaitAsync(deadline.Token);
        }

        if (requestDuringInitialize)
        {
            await SendAsync();
            await confirmReadEntered.Task.WaitAsync(deadline.Token);
            await EnterInitializeAsync();
        }
        var requestTask = new ZLinkRouteSpotRequestCall<RelocatableUserSpotRequest>(
            sender,
            handle,
            new RelocatableUserSpotRequest("initializing-request"),
            instanceSpotType: null
        )
            .Timeout(TimeSpan.FromSeconds(5))
            .Async<RelocatableUserSpotMessage>(deadline.Token)
            .AsTask();

        if (!requestDuringInitialize)
        {
            await confirmReadEntered.Task.WaitAsync(deadline.Token);
            await SendAsync();
        }
        await WaitUntilAsync(() =>
            backend.NativeNode._ownedMailboxes.TryGetValue(key, out var mailbox)
            && mailbox.Count == 1
        );
        if (drainBeforeInitialize)
        {
            releaseConfirmRead.TrySetResult();
            await WaitUntilAsync(() => state.Routes.Count == 2);
            Assert.Contains(state.Routes, route => route.CanReply);
        }
        if (!requestDuringInitialize)
            await EnterInitializeAsync();
        Assert.Empty(targetTracker.Executed);
        targetTracker.ReleaseInitialize.TrySetResult();

        var result = await relocation.WaitAsync(deadline.Token);
        Assert.True(result.Completed, result.ToString());
        target.Store.AfterRead = null;
        releaseConfirmRead.TrySetResult();
        var reply = await requestTask.WaitAsync(deadline.Token);
        Assert.Equal("initializing-request", reply.Marker);
        await WaitUntilAsync(() => targetTracker.Executed.Count == 2);
        Assert.Equal(
            new[] { "initializing-request", "initializing-send" },
            targetTracker.Executed.OrderBy(static marker => marker, StringComparer.Ordinal)
        );
        Assert.Same(state.Target, backend.Pump.RegisterSpot(spotId).Target);
        Assert.True(state.Routes.IsEmpty);
        Assert.Equal(1, targetTracker.Initializations);
    }

    [Fact]
    public async Task Reserved_user_spot_disposal_settles_ingress_before_replacement()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        var spotId = spot.SpotId;
        var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        var completions = new ZLinkMeshCompletionTable();
        await using var pump = new ZLinkMeshDispatchPump(target, completions);
        pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);
        var reserved = new ZLinkBackendSpotWrapper(target, spot, pump, completions);
        var state = pump.RegisterSpot(spotId, spot);
        pump.EnsureStarted();

        using var send = Message.From("staged-send");
        using var request = Message.From("staged-request");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [send],
                SendFlags.None,
                metadata: default
            )
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(42, 202),
                target.Status().LifecycleGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [request],
                out var transportRequestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => staging.Requests.Count == 2);
        staging.Complete(accepted: true);
        await WaitUntilAsync(() => state.Routes.Count == 2);
        Assert.Contains(state.Routes, static route => route.CanReply);
        await reserved.DisposeAsync();

        var next = (ZLinkManagedSpot)
            target.GetOrCreateReservedSpot(
                spotId,
                SpotGeneration,
                CommittedAuthorityGeneration,
                out var created
            );
        Assert.True(created);
        await using var replacement = new ZLinkBackendSpotWrapper(target, next, pump, completions);
        var received = new ConcurrentQueue<string>();
        replacement.OnDispatchEvent(info =>
        {
            if (info.Event == ZLinkBackendSpotDispatchEvent.RouteReadable)
                while (replacement.RecvRoute(RecvFlags.DontWait) is { } route)
                    using (route)
                        received.Enqueue(ReadPartsText(route.Parts));
            return (ValueTask.CompletedTask, null);
        });

        var completion = await WaitForCompletionAsync(source, transportRequestOp);
        Assert.Equal((int)RequestResult.InternalError, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, completion.FailureErrno);
        Assert.Empty(completion.Payload);
        await drops.AssertDroppedAsync(1);
        Assert.True(state.Routes.IsEmpty);
        using var followUp = Message.From("after-reregister");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spotId,
                SpotGeneration,
                [followUp],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => received.Any(static item => item == "after-reregister"));
        Assert.Equal(new[] { "after-reregister" }, received.ToArray());
        await pump.DisposeAsync();
        await runner.StopAsync();
        errors.Dispose();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Remote_staged_user_spot_late_confirm_after_unregister_does_not_handoff_to_reregistered_spot(
        bool reregisterBeforeConfirm
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, MeshName);
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        using var drops = new IngressDrops(target);
        var (sourceRid, targetRid, spot, staging) = await StartPairWithStagedUserSpotAsync(
            source,
            target
        );
        await using var harness = await SpotDispatchHarness.CreateAsync(target, spot);
        var targetNodeGeneration = target.Status().LifecycleGeneration;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decision = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        staging.OnConfirmLookup = _ =>
            () =>
            {
                entered.TrySetResult();
                return decision.Task;
            };

        using var sendPayload = Message.From("late-send");
        using var requestPayload = Message.From("late-follow-request");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [sendPayload],
                SendFlags.None,
                metadata: default
            )
        );
        Assert.Equal(
            SubmitResult.Ok,
            source.MessageFollowRequestToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                new MeshOperationId(47, 701),
                targetNodeGeneration,
                CommittedAuthorityGeneration,
                OwnerLeaseGeneration,
                messageFollowHopCount: 1,
                deadlineUnixMs: FutureDeadlineUnixMs(),
                [requestPayload],
                out var requestOp,
                TimeSpan.FromSeconds(5),
                SendFlags.None,
                metadata: default
            )
        );

        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await WaitUntilAsync(() => staging.Requests.Count == 2);

        // Unregister the discarded target while the confirmation read is still in flight.
        spot.Dispose();
        await harness.UnregisterAsync(spot.SpotId);

        ZLinkManagedSpot? replacement = null;
        ZLinkMeshDispatchPump.SpotDispatchState? replacementState = null;
        var replacementExecuted = new ConcurrentQueue<string>();
        if (reregisterBeforeConfirm)
            (replacement, replacementState) = RegisterReplacementSpot();

        decision.TrySetResult(true);

        var completion = await WaitForCompletionAsync(source, requestOp);
        Assert.Equal((int)RequestResult.InternalError, completion.TerminalResult);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, completion.FailureErrno);
        Assert.Equal(string.Empty, completion.Payload);
        await drops.AssertDroppedAsync(1);
        Assert.Equal(0, harness.QueuedCount);
        Assert.Equal(0, harness.ExecutedCount);

        if (!reregisterBeforeConfirm)
            (replacement, replacementState) = RegisterReplacementSpot();

        Assert.True(replacementState!.Routes.IsEmpty);
        using var followUp = Message.From("after-reregister");
        Assert.Equal(
            SubmitResult.Ok,
            source.SendToSpot(
                sourceRid.ToHex(),
                targetRid,
                spot.SpotId,
                SpotGeneration,
                [followUp],
                SendFlags.None,
                metadata: default
            )
        );
        await WaitUntilAsync(() => replacementExecuted.Contains("after-reregister"));
        Assert.Equal(new[] { "after-reregister" }, replacementExecuted.ToArray());
        Assert.Equal(0, harness.ExecutedCount);
        await harness.UnregisterStateAsync(spot.SpotId, replacementState);
        replacement!.Dispose();

        (
            ZLinkManagedSpot Spot,
            ZLinkMeshDispatchPump.SpotDispatchState State
        ) RegisterReplacementSpot()
        {
            var next = (ZLinkManagedSpot)
                target.GetOrCreateReservedSpot(
                    spot.SpotId,
                    SpotGeneration,
                    CommittedAuthorityGeneration,
                    out var created
                );
            Assert.True(created);
            var nextState = harness.RegisterReplacement(next, replacementExecuted);
            return (next, nextState);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Local_confirmed_request_completes_when_registration_changes(bool replace)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var (nodeRid, spot, staging) = StartLocalStagedNode(node);
        await using var harness = await SpotDispatchHarness.CreateAsync(node, spot);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decision = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        staging.OnConfirmLookup = _ =>
            () =>
            {
                entered.TrySetResult();
                return decision.Task;
            };
        using var payload = Message.From("local-request");
        var admission = new ZLinkRequestAdmission();
        var request = node.RequestToSpotDirectAsync(
                nodeRid.ToHex(),
                nodeRid,
                spot.SpotId,
                SpotGeneration,
                [payload],
                SendFlags.None,
                metadata: default,
                TimeSpan.FromSeconds(5),
                CancellationToken.None,
                requestAdmission: admission
            )
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        spot.Dispose();
        await harness.UnregisterAsync(spot.SpotId);
        ZLinkManagedSpot? replacement = null;
        if (replace)
        {
            replacement = (ZLinkManagedSpot)
                node.GetOrCreateReservedSpot(
                    spot.SpotId,
                    SpotGeneration,
                    CommittedAuthorityGeneration,
                    out var created
                );
            Assert.True(created);
            harness.RegisterReplacement(replacement);
        }
        decision.TrySetResult(true);
        var error = await Assert.ThrowsAsync<ZLinkRequestTerminalException>(() => request);
        Assert.Equal(RequestResult.InternalError, error.Result);
        Assert.Equal((int)Pb.FrameworkErrorCode.RouteNotConnected, error.FailureErrno);
        Assert.False(admission.IsAdmitted);
        Assert.Equal(0, harness.ExecutedCount);
        replacement?.Dispose();
    }

    [Fact]
    public void Route_construction_failure_releases_parts_and_payload_owner_once()
    {
        var state = new ZLinkMeshDispatchPump.SpotDispatchState(null);
        using var first = Message.From("first");
        using var second = Message.From("second");
        var disposed = 0;
        var owner = new TrackingDisposable(() => disposed++);
        var metadata = new Pb.MetadataFrame();
        metadata.Items.Add(new Pb.MetadataEntry { Key = "duplicate", Value = "first" });
        metadata.Items.Add(new Pb.MetadataEntry { Key = "duplicate", Value = "second" });
        var record = new MeshReceiveRecord(
            MeshRecordKind.SpotSend,
            MeshReadyDomains.Application,
            RoutingId.From("remote-source"),
            "sender",
            1,
            default,
            default,
            MeshOperationKind.SpotRequest,
            null,
            null,
            metadata,
            0,
            2,
            0,
            0,
            null
        );

        using (var batch = new MeshReceiveBatch())
        {
            batch.Add(record, [first, second], owner);
            Assert.Throws<ArgumentException>(() =>
                ZLinkMeshDispatchPump.TryEnqueueRoute(state, default, batch, 0, record, null)
            );
            Assert.Empty(state.Routes);
            Assert.Equal(1, disposed);
            Assert.True(MessageTestAssertions.IsDisposed(first));
            Assert.True(MessageTestAssertions.IsDisposed(second));
        }
        Assert.Equal(1, disposed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pump_settles_unpublished_spot_ingress_once(bool request)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (_, spot, _) = StartLocalStagedNode(target);
        var proxy = System.Reflection.DispatchProxy.Create<IMeshNode, SingleClaimProxy>();
        var node = (SingleClaimProxy)(object)proxy;
        var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        await using var pump = new ZLinkMeshDispatchPump(proxy, new ZLinkMeshCompletionTable());
        pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);
        var state = pump.RegisterSpot(spot.SpotId, spot);
        using var drops = new IngressDrops(target);
        var replies = new ConcurrentQueue<(RequestResult, uint)>();
        var released = 0;
        node.SpotId = spot.SpotId;
        node.Record = new MeshReceiveRecord(
            request ? MeshRecordKind.SpotRequest : MeshRecordKind.SpotSend,
            MeshReadyDomains.Application,
            RoutingId.From("remote-source"),
            "sender",
            1,
            default,
            request ? new MeshOperationId(48, 801) : default,
            request ? MeshOperationKind.SpotRequest : default,
            null,
            null,
            null,
            0,
            0,
            0,
            0,
            new SpotTargetAdmission(() => Task.FromResult(DeliveryDecision.Accepted), null),
            targetSpot: spot,
            reply: request ? _ => SubmitResult.Ok : null,
            terminalReply: (result, code) =>
            {
                replies.Enqueue((result, code));
                return SubmitResult.Ok;
            }
        );
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        var permit = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        permit.MarkQueued();
        node.PayloadOwner = new ZLinkApplicationJobQueueRecordOwner(
            new TrackingDisposable(() => Interlocked.Increment(ref released)),
            permit
        );
        pump.EnsureStarted();
        node.SignalReady();
        await WaitUntilAsync(() => state.Routes.Count == 1);
        spot.Dispose();
        await pump.UnregisterSpotAsync(spot.SpotId, state);
        await pump.DisposeAsync();
        await runner.StopAsync();
        errors.Dispose();
        Assert.Empty(state.Routes);
        Assert.Equal(1, Volatile.Read(ref released));
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        if (request)
        {
            Assert.Equal(
                (RequestResult.InternalError, (uint)Pb.FrameworkErrorCode.RouteNotConnected),
                Assert.Single(replies)
            );
            drops.AssertNoRequestDrops();
        }
        else
        {
            Assert.Empty(replies);
            await drops.AssertDroppedAsync(1);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pump_settles_unregistered_spot_by_confirmation(bool confirmed)
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (_, spot, _) = StartLocalStagedNode(target);
        var proxy = System.Reflection.DispatchProxy.Create<IMeshNode, SingleClaimProxy>();
        var node = (SingleClaimProxy)(object)proxy;
        var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        await using var pump = new ZLinkMeshDispatchPump(proxy, new ZLinkMeshCompletionTable());
        pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);
        var state = pump.RegisterSpot(spot.SpotId, spot);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decision = new TaskCompletionSource<DeliveryDecision>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var rejectCount = 0;
        var replies = new ConcurrentQueue<(RequestResult, uint)>();
        var payloadDisposed = 0;
        var admission = new ZLinkRequestAdmission();
        node.SpotId = spot.SpotId;
        node.Record = new MeshReceiveRecord(
            MeshRecordKind.SpotRequest,
            MeshReadyDomains.Application,
            RoutingId.From("remote-source"),
            "sender",
            1,
            default,
            new MeshOperationId(48, 801),
            MeshOperationKind.SpotRequest,
            null,
            null,
            null,
            0,
            0,
            0,
            0,
            new SpotTargetAdmission(
                () =>
                {
                    entered.TrySetResult();
                    return decision.Task;
                },
                _ => Interlocked.Increment(ref rejectCount),
                admission
            ),
            targetSpot: spot,
            reply: _ => SubmitResult.Ok,
            terminalReply: (result, code) =>
            {
                replies.Enqueue((result, code));
                return SubmitResult.Ok;
            }
        );
        node.PayloadOwner = new TrackingDisposable(() =>
            Interlocked.Increment(ref payloadDisposed)
        );

        pump.EnsureStarted();
        node.SignalReady();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        spot.Dispose();
        await pump.UnregisterSpotAsync(spot.SpotId, state);
        decision.TrySetResult(confirmed ? DeliveryDecision.Accepted : DeliveryDecision.Rejected);

        await WaitUntilAsync(() => Volatile.Read(ref payloadDisposed) > 0);
        Assert.Equal(confirmed ? 0 : 1, Volatile.Read(ref rejectCount));
        if (confirmed)
            Assert.Equal(
                (RequestResult.InternalError, (uint)Pb.FrameworkErrorCode.RouteNotConnected),
                Assert.Single(replies)
            );
        else
            Assert.Empty(replies);
        Assert.Equal(1, Volatile.Read(ref payloadDisposed));
        Assert.False(admission.IsAdmitted);

        var nextState = pump.RegisterSpot(spot.SpotId);
        Assert.True(nextState.Routes.IsEmpty);
        await pump.DisposeAsync();
        await runner.StopAsync();
        errors.Dispose();
    }

    [Fact]
    public async Task Pump_settles_each_confirmed_request_in_one_claim()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (_, spot, _) = StartLocalStagedNode(target);
        var proxy = System.Reflection.DispatchProxy.Create<IMeshNode, SingleClaimProxy>();
        var node = (SingleClaimProxy)(object)proxy;
        using var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        await using var pump = new ZLinkMeshDispatchPump(proxy, new ZLinkMeshCompletionTable());
        pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);
        var replies = new ConcurrentQueue<(int, RequestResult, uint)>();
        var firstReleased = 0;
        var secondReleased = 0;
        node.SpotId = spot.SpotId;
        node.Record = Request(1, SubmitResult.NotConnected);
        node.PayloadOwner = new TrackingDisposable(() => Interlocked.Increment(ref firstReleased));
        node.SecondRecord = Request(2, SubmitResult.Ok);
        node.SecondOwner = new TrackingDisposable(() => Interlocked.Increment(ref secondReleased));
        spot.Dispose();
        pump.EnsureStarted();
        node.SignalReady();
        await WaitUntilAsync(() => Volatile.Read(ref secondReleased) > 0);
        await pump.DisposeAsync();
        await runner.StopAsync();
        Assert.Equal(1, Volatile.Read(ref firstReleased));
        Assert.Equal(1, Volatile.Read(ref secondReleased));
        var code = (uint)Pb.FrameworkErrorCode.RouteNotConnected;
        Assert.Equal(
            new[]
            {
                (1, RequestResult.InternalError, code),
                (2, RequestResult.InternalError, code),
            },
            replies.ToArray()
        );

        MeshReceiveRecord Request(int id, SubmitResult submission) =>
            new(
                MeshRecordKind.SpotRequest,
                MeshReadyDomains.Application,
                RoutingId.From("remote-source"),
                "sender",
                1,
                default,
                new MeshOperationId(48, (ulong)id),
                MeshOperationKind.SpotRequest,
                null,
                null,
                null,
                0,
                0,
                0,
                0,
                new SpotTargetAdmission(() => Task.FromResult(DeliveryDecision.Accepted), null),
                targetSpot: spot,
                reply: _ => SubmitResult.Ok,
                terminalReply: (result, failure) =>
                {
                    replies.Enqueue((id, result, failure));
                    return submission;
                }
            );
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task Same_spot_id_reregistration_before_previous_unregister_isolates_replacement_state(
        bool bindHandlerBeforeUnregister,
        bool registerDisposedSpotAfterReplacement
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, MeshName);
        var (_, spotA, _) = StartLocalStagedNode(target);
        var spotId = spotA.SpotId;

        var proxy = System.Reflection.DispatchProxy.Create<IMeshNode, MultiClaimProxy>();
        var node = (MultiClaimProxy)(object)proxy;
        var errors = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
        var completions = new ZLinkMeshCompletionTable();
        await using var pump = new ZLinkMeshDispatchPump(proxy, completions);
        pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);

        var wrapperA = new ZLinkBackendSpotWrapper(proxy, spotA, pump, completions);
        var executedA = new ConcurrentQueue<string>();
        var executedStaleA = 0;
        var executedB = new ConcurrentQueue<string>();
        wrapperA.OnDispatchEvent(info =>
        {
            if (info.Event == ZLinkBackendSpotDispatchEvent.RouteReadable)
                while (wrapperA.RecvRoute(RecvFlags.DontWait) is { } route)
                    using (route)
                        executedA.Enqueue(ReadPartsText(route.Parts));
            return (ValueTask.CompletedTask, null);
        });

        var enteredA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var decisionA = new TaskCompletionSource<DeliveryDecision>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var repliesA = new ConcurrentQueue<(RequestResult, uint)>();
        var disposedA = 0;
        var admissionA = new ZLinkRequestAdmission();
        node.EnqueueClaim(
            spotId,
            new MeshReceiveRecord(
                MeshRecordKind.SpotRequest,
                MeshReadyDomains.Application,
                RoutingId.From("remote-source"),
                "sender",
                1,
                default,
                new MeshOperationId(49, 901),
                MeshOperationKind.SpotRequest,
                null,
                null,
                null,
                0,
                0,
                0,
                0,
                new SpotTargetAdmission(
                    () =>
                    {
                        enteredA.TrySetResult();
                        return decisionA.Task;
                    },
                    _ => Assert.Fail("Expected a confirmed request."),
                    admissionA
                ),
                targetSpot: spotA,
                reply: _ => SubmitResult.Ok,
                terminalReply: (result, code) =>
                {
                    repliesA.Enqueue((result, code));
                    return SubmitResult.Ok;
                }
            ),
            Array.Empty<Message>(),
            new TrackingDisposable(() => Interlocked.Increment(ref disposedA))
        );

        pump.EnsureStarted();
        node.SignalReady();
        await enteredA.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Dispose A's native registration while holding its pump unregistration.
        spotA.Dispose();
        var spotB = (ZLinkManagedSpot)
            target.GetOrCreateReservedSpot(
                spotId,
                SpotGeneration,
                CommittedAuthorityGeneration,
                out var created
            );
        Assert.True(created);
        Assert.False(ReferenceEquals(spotA, spotB));

        var wrapperB = new ZLinkBackendSpotWrapper(proxy, spotB, pump, completions);

        void AttachHandlerB() =>
            wrapperB.OnDispatchEvent(info =>
            {
                if (info.Event == ZLinkBackendSpotDispatchEvent.RouteReadable)
                    while (wrapperB.RecvRoute(RecvFlags.DontWait) is { } route)
                        using (route)
                            executedB.Enqueue(ReadPartsText(route.Parts));
                return (ValueTask.CompletedTask, null);
            });

        if (bindHandlerBeforeUnregister)
            AttachHandlerB();

        wrapperA.OnDispatchEvent(info =>
        {
            if (info.Event == ZLinkBackendSpotDispatchEvent.RouteReadable)
                Interlocked.Increment(ref executedStaleA);
            return (ValueTask.CompletedTask, null);
        });

        if (registerDisposedSpotAfterReplacement)
        {
            Assert.False(spotA.IsActive);
            var lateWrapper = new ZLinkBackendSpotWrapper(proxy, spotA, pump, completions);
            await lateWrapper.DisposeAsync();
        }

        await wrapperA.DisposeAsync();

        if (!bindHandlerBeforeUnregister)
            AttachHandlerB();

        decisionA.TrySetResult(DeliveryDecision.Accepted);
        await WaitUntilAsync(() => Volatile.Read(ref disposedA) > 0 && !repliesA.IsEmpty);
        Assert.Equal(
            (RequestResult.InternalError, (uint)Pb.FrameworkErrorCode.RouteNotConnected),
            Assert.Single(repliesA)
        );
        Assert.Equal(1, Volatile.Read(ref disposedA));
        Assert.False(admissionA.IsAdmitted);

        // A's stale registration token must not rekey B.
        Assert.Throws<InvalidOperationException>(() =>
            wrapperA.SetRoutingId(RoutingId.From($"rekey-{Guid.NewGuid():N}"))
        );

        var directMessage = Message.From("b-direct");
        var stagingMessage = Message.From("b-staging");
        var rejectB = 0;
        var admissionB = new ZLinkRequestAdmission();

        node.EnqueueClaim(
            spotId,
            new MeshReceiveRecord(
                MeshRecordKind.SpotSend,
                MeshReadyDomains.Application,
                RoutingId.From("remote-source"),
                "sender",
                1,
                default,
                new MeshOperationId(49, 902),
                MeshOperationKind.SpotRequest,
                null,
                null,
                null,
                0,
                1,
                0,
                0,
                null
            ),
            [directMessage],
            payloadOwner: null
        );
        node.EnqueueClaim(
            spotId,
            new MeshReceiveRecord(
                MeshRecordKind.SpotSend,
                MeshReadyDomains.Application,
                RoutingId.From("remote-source"),
                "sender",
                1,
                default,
                new MeshOperationId(49, 903),
                MeshOperationKind.SpotRequest,
                null,
                null,
                null,
                0,
                1,
                0,
                0,
                new SpotTargetAdmission(
                    () => Task.FromResult(DeliveryDecision.Accepted),
                    _ => Interlocked.Increment(ref rejectB),
                    admissionB
                ),
                targetSpot: spotB
            ),
            [stagingMessage],
            payloadOwner: null
        );
        node.SignalReady();

        await WaitUntilAsync(() => executedB.Count == 2);
        await WaitUntilAsync(() => admissionB.IsAdmitted);
        Assert.True(admissionB.IsAdmitted);
        Assert.Equal(0, Volatile.Read(ref rejectB));
        Assert.Equal(0, Volatile.Read(ref executedStaleA));
        Assert.Empty(executedA);
        Assert.Equal(
            new[] { "b-direct", "b-staging" },
            executedB.OrderBy(static item => item, StringComparer.Ordinal).ToArray()
        );

        await wrapperB.DisposeAsync();
        await pump.DisposeAsync();
        await runner.StopAsync();
        errors.Dispose();
    }

    private class MultiClaimProxy : System.Reflection.DispatchProxy
    {
        private readonly ConcurrentQueue<(
            string SpotId,
            MeshReceiveRecord Record,
            IReadOnlyList<Message> Parts,
            IDisposable? PayloadOwner
        )> _claims = new();
        private Func<MeshReadyDomains, MeshReadyDomains>? _onReady;

        internal void EnqueueClaim(
            string spotId,
            MeshReceiveRecord record,
            IReadOnlyList<Message> parts,
            IDisposable? payloadOwner
        ) => _claims.Enqueue((spotId, record, parts, payloadOwner));

        internal void SignalReady() => _onReady?.Invoke(MeshReadyDomains.Application);

        protected override object? Invoke(
            System.Reflection.MethodInfo? targetMethod,
            object?[]? args
        )
        {
            switch (targetMethod?.Name)
            {
                case nameof(IMeshNode.SetReadyHandler):
                    _onReady = args![0] as Func<MeshReadyDomains, MeshReadyDomains>;
                    return null;
                case nameof(IMeshNode.CloseSubmissions):
                    return null;
                case nameof(IMeshNode.DrainReadyAsync):
                {
                    if (_claims.TryDequeue(out var next))
                    {
                        ((MeshReadyBatch)args![1]!).Add(
                            new(
                                MeshOwnerKind.Spot,
                                MeshReadyDomains.Application,
                                next.SpotId,
                                default
                            ),
                            new MeshClaim
                            {
                                Receiver = (batch, _) =>
                                {
                                    batch.Add(next.Record, next.Parts, next.PayloadOwner);
                                    return ValueTask.FromResult(true);
                                },
                            }
                        );
                    }
                    return ValueTask.FromResult(!_claims.IsEmpty);
                }
                default:
                    throw new NotSupportedException(targetMethod?.Name);
            }
        }
    }

    private sealed class TrackingDisposable(Action onDispose) : IDisposable
    {
        public void Dispose() => onDispose();
    }

    private class SingleClaimProxy : System.Reflection.DispatchProxy
    {
        private Func<MeshReadyDomains, MeshReadyDomains>? _onReady;
        private int _drained;

        internal string SpotId { get; set; } = string.Empty;
        internal MeshReceiveRecord? Record { get; set; }
        internal IDisposable? PayloadOwner { get; set; }
        internal MeshReceiveRecord? SecondRecord { get; set; }
        internal IDisposable? SecondOwner { get; set; }

        internal void SignalReady() => _onReady?.Invoke(MeshReadyDomains.Application);

        protected override object? Invoke(
            System.Reflection.MethodInfo? targetMethod,
            object?[]? args
        )
        {
            switch (targetMethod?.Name)
            {
                case nameof(IMeshNode.SetReadyHandler):
                    _onReady = args![0] as Func<MeshReadyDomains, MeshReadyDomains>;
                    return null;
                case nameof(IMeshNode.CloseSubmissions):
                    return null;
                case nameof(IMeshNode.DrainReadyAsync):
                {
                    if (Interlocked.Exchange(ref _drained, 1) == 0 && Record is { } record)
                    {
                        var owner = PayloadOwner;
                        ((MeshReadyBatch)args![1]!).Add(
                            new(MeshOwnerKind.Spot, MeshReadyDomains.Application, SpotId, default),
                            new MeshClaim
                            {
                                Receiver = (batch, _) =>
                                {
                                    batch.Add(record, Array.Empty<Message>(), owner);
                                    if (SecondRecord is { } second)
                                        batch.Add(second, Array.Empty<Message>(), SecondOwner);
                                    return ValueTask.FromResult(true);
                                },
                            }
                        );
                    }
                    return ValueTask.FromResult(false);
                }
                default:
                    throw new NotSupportedException(targetMethod?.Name);
            }
        }
    }

    private static bool IsAuthorityKey(ZLinkStoreKey key, string spotId) =>
        key.Value.StartsWith("authority\0", StringComparison.Ordinal)
        && key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal);

    private static async Task<RelocatableSpotHost> StartRelocatableUserSpotHostAsync(
        SpotCloseFaultStore? sharedStore = null,
        IZLinkRelocationStore? relocationStore = null,
        bool clientOnly = false,
        bool separateStore = false,
        bool preserveState = false
    )
    {
        var store =
            sharedStore is null ? new SpotCloseFaultStore(new ZLinkInMemoryProviderLocationStore())
            : separateStore ? new SpotCloseFaultStore(sharedStore.Inner)
            : sharedStore;
        var tracker = new RelocatableUserSpotTracker();
        var services = new ServiceCollection();
        services.AddSingleton(tracker);
        services.AddTransient<RelocatableUserSpotMessageHandler>();
        services.AddTransient<RelocatableUserSpotRequestHandler>();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.AddRelocationStore(relocationStore ?? new InMemoryRelocationStore());
            options.ConfigureLocations().PollingInterval = TimeSpan.FromMilliseconds(10);
            if (clientOnly)
            {
                options
                    .AddRouteMesh(SpotCloseHost.MeshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix("user-spot-client")
                    .Objects()
                    .Client();
                return;
            }
            options
                .AddRouteMesh(SpotCloseHost.MeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingIdPrefix("user-spot-stage")
                .Objects()
                .Server()
                .AddEntrySpot<RelocatableEntrySpot>()
                .AddSpotFactory<RelocatableUserSpot>(
                    RelocatableUserSpotType,
                    factory =>
                    {
                        factory.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide);
                        if (preserveState)
                            factory.PreserveStateWith<RelocatableUserSpotAdapter>();
                        else
                            factory.RecreateOnRelocation();
                    }
                );
        });
        var provider = services.BuildServiceProvider();
        provider
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .DispatchOptions.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            return new RelocatableSpotHost(provider, hosted, store, tracker);
        }
        catch
        {
            await provider.DisposeAsync();
            throw;
        }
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

    private static (
        RoutingId NodeRid,
        ZLinkManagedSpot Spot,
        StagingTargetStub Staging
    ) StartLocalStagedNode(ZLinkManagedMeshNode node)
    {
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
        return (nodeRid, spot, staging);
    }

    private static ulong FutureDeadlineUnixMs() =>
        checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds());

    private static string ReadPartsText(IReadOnlyList<Message> parts)
    {
        try
        {
            return string.Concat(
                parts.Select(part => Encoding.UTF8.GetString(part.AsReadOnlySpan()))
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static async Task<(
        int TerminalResult,
        int FailureErrno,
        string Payload
    )> WaitForCompletionAsync(
        ZLinkManagedMeshNode node,
        MeshOperationId operationId,
        Func<MeshReceiveRecord, string, bool>? completed = null
    )
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var ready = new MeshReadyBatch();
        while (true)
        {
            (int TerminalResult, int FailureErrno, string Payload)? completedResult = null;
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
                        if (record.Kind != MeshRecordKind.Completion)
                            continue;
                        if (completed is null && record.OperationId != operationId)
                            continue;
                        var payload = ReadPartsText(batch.RetainMessage(index));
                        if (completed is null)
                            return (record.TerminalResult, record.FailureErrno, payload);
                        if (completed(record, payload))
                            completedResult = (record.TerminalResult, record.FailureErrno, payload);
                    }
                    batch.Reset();
                }
            }
            if (completedResult is { } result)
                return result;
            await Task.Delay(10, deadline.Token);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (!condition())
            await Task.Delay(10, deadline.Token);
    }

    private sealed record ExecutedRouteRecord(MeshRecordKind Kind, byte HopCount, string Payload);

    private sealed class SpotDispatchHarness : IAsyncDisposable
    {
        private readonly ZLinkMeshDispatchPump _pump;
        private readonly ZLinkMeshCompletionTable _completions;
        private readonly ZLinkManagedSpot _spot;
        private readonly ZLinkMeshDispatchPump.SpotDispatchState _state;
        private readonly ZLinkSpotSerialExecutor _executor;
        private readonly ZLinkRuntimeErrorSink _errors;
        private readonly ZLinkRuntimeTaskRunner _runner;
        private readonly ZLinkSpotExecutionRelocationSeal _seal;
        private readonly ConcurrentQueue<string> _executed = new();
        private readonly ConcurrentQueue<ExecutedRouteRecord> _executedRoutes = new();
        private int _queuedCount;
        private int _opened;

        private SpotDispatchHarness(
            ZLinkMeshDispatchPump pump,
            ZLinkMeshCompletionTable completions,
            ZLinkManagedSpot spot,
            ZLinkMeshDispatchPump.SpotDispatchState state,
            ZLinkSpotSerialExecutor executor,
            ZLinkRuntimeErrorSink errors,
            ZLinkRuntimeTaskRunner runner,
            ZLinkSpotExecutionRelocationSeal seal
        )
        {
            _pump = pump;
            _completions = completions;
            _spot = spot;
            _state = state;
            _executor = executor;
            _errors = errors;
            _runner = runner;
            _seal = seal;
        }

        internal async ValueTask AssertNoExecutionAsync(int expectedQueuedCount = 0)
        {
            Assert.Same(_state, _pump.RegisterSpot(_spot.SpotId, _spot));
            await _executor.RunIngressAsync(static () => ValueTask.CompletedTask);
            Assert.True(_executor.HasRelocationBarrier);
            Assert.True(_state.Routes.IsEmpty);
            Assert.Equal(expectedQueuedCount, QueuedCount);
            Assert.Equal(expectedQueuedCount + 1, _executor.PendingApplicationCount);
            Assert.Equal(0, ExecutedCount);
        }

        internal int QueuedCount => Volatile.Read(ref _queuedCount);
        internal int ExecutedCount => _executed.Count;
        internal string[] Executed => _executed.ToArray();
        internal ExecutedRouteRecord[] ExecutedRoutes => _executedRoutes.ToArray();

        internal ValueTask UnregisterAsync(string spotId) =>
            _pump.UnregisterSpotAsync(spotId, _state);

        internal ValueTask UnregisterStateAsync(
            string spotId,
            ZLinkMeshDispatchPump.SpotDispatchState state
        ) => _pump.UnregisterSpotAsync(spotId, state);

        internal ZLinkMeshDispatchPump.SpotDispatchState RegisterReplacement(
            ZLinkManagedSpot spot,
            ConcurrentQueue<string>? executed = null
        )
        {
            executed ??= _executed;
            var nextState = _pump.RegisterSpot(spot.SpotId, spot);
            _pump.SetDispatchHandler(
                spot.SpotId,
                info =>
                {
                    if (info.Event == ZLinkBackendSpotDispatchEvent.RouteReadable)
                        while (nextState.Routes.TryDequeue(out var route))
                            using (route)
                                executed.Enqueue(ReadPartsText(route.Parts));
                    return (ValueTask.CompletedTask, null);
                },
                nextState
            );
            return nextState;
        }

        internal Task<(int TerminalResult, int FailureErrno, string Payload)> RegisterCompletion(
            MeshOperationId correlationId
        )
        {
            var tcs = new TaskCompletionSource<(int, int, string)>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Assert.True(
                _completions.Register(
                    correlationId,
                    (record, parts) =>
                        tcs.TrySetResult(
                            (record.TerminalResult, record.FailureErrno, ReadPartsText(parts))
                        )
                )
            );
            return tcs.Task;
        }

        internal static async Task<SpotDispatchHarness> CreateAsync(
            ZLinkManagedMeshNode node,
            ZLinkManagedSpot spot
        )
        {
            var errors = new ZLinkRuntimeErrorSink();
            var runner = new ZLinkRuntimeTaskRunner(errors, CancellationToken.None);
            var completions = new ZLinkMeshCompletionTable();
            var pump = new ZLinkMeshDispatchPump(node, completions);
            var state = pump.RegisterSpot(spot.SpotId, spot);
            var executor = new ZLinkSpotSerialExecutor(
                null!,
                () => false,
                CancellationToken.None,
                errors
            );
            await executor.BeginTargetPreparationAsync();
            var seal =
                await executor.TrySealRelocationAsync()
                ?? throw new InvalidOperationException("Target preparation seal was not created.");
            var savedWork = new ZLinkRelocationQueuedJob(
                1,
                new ZLinkServiceWireCodec.FrozenRecord(
                    new Pb.FrozenRecord(),
                    ReadOnlyMemory<byte>.Empty
                )
            );
            var harness = new SpotDispatchHarness(
                pump,
                completions,
                spot,
                state,
                executor,
                errors,
                runner,
                seal
            );
            _ = await executor.ImportAcceptedRelocationAsync(
                seal,
                savedWork,
                (_, _) =>
                {
                    harness._executed.Enqueue("saved-work");
                    return ValueTask.CompletedTask;
                },
                static () => { }
            );
            pump.SetNodeRouteHandler(static (_, _) => ValueTask.CompletedTask, runner);
            pump.SetDispatchHandler(spot.SpotId, harness.OnSpotDispatchEvent);
            pump.EnsureStarted();
            return harness;
        }

        internal async ValueTask OpenTargetAdmissionAsync()
        {
            if (Interlocked.Exchange(ref _opened, 1) != 0)
                return;
            Assert.True(
                await _executor.TryOpenRelocationAfterMessageFollowAsync(
                    _seal,
                    static () => { },
                    static () => ValueTask.CompletedTask
                )
            );
        }

        private (
            ValueTask Completion,
            Func<CancellationToken, ValueTask>? Drain
        ) OnSpotDispatchEvent(ZLinkBackendSpotDispatchInfo info)
        {
            if (info.Event != ZLinkBackendSpotDispatchEvent.RouteReadable)
                return (ValueTask.CompletedTask, null);
            return (_executor.RunIngressAsync(DrainRoutesOnLaneAsync), null);
        }

        private ValueTask DrainRoutesOnLaneAsync()
        {
            while (_state.Routes.TryDequeue(out var route))
            {
                var payload = string.Concat(
                    route.Parts.Select(part => Encoding.UTF8.GetString(part.AsReadOnlySpan()))
                );
                var kind = route.CanReply ? MeshRecordKind.SpotRequest : MeshRecordKind.SpotSend;
                var hopCount = route.MessageFollowHopCount;
                var admission = _executor.QueueAcceptedOnLane(
                    acceptedJournalLength: 0,
                    acceptedJournalFactory: static () => ReadOnlyMemory<byte>.Empty,
                    (_, _) =>
                    {
                        _executed.Enqueue(payload);
                        _executedRoutes.Enqueue(new ExecutedRouteRecord(kind, hopCount, payload));
                        if (route.CanReply)
                        {
                            using var replyPart = Message.From($"reply:{payload}");
                            Assert.Equal(SubmitResult.Ok, route.Reply([replyPart]));
                        }
                        route.Dispose();
                        return ValueTask.CompletedTask;
                    },
                    route.Dispose,
                    previousOwnerMessageFollow: hopCount != 0,
                    out _
                );
                if (admission != ZLinkAcceptedWorkAdmission.Accepted)
                {
                    route.Dispose();
                    continue;
                }
                Interlocked.Increment(ref _queuedCount);
            }
            return ValueTask.CompletedTask;
        }

        public async ValueTask DisposeAsync()
        {
            await _pump.DisposeAsync();
            await _runner.StopAsync();
            await _executor.DisposeAsync();
            _errors.Dispose();
        }
    }

    private sealed class RelocatableSpotHost(
        ServiceProvider provider,
        IHostedService hosted,
        SpotCloseFaultStore store,
        RelocatableUserSpotTracker tracker
    ) : IAsyncDisposable
    {
        internal ServiceProvider Provider => provider;
        internal ZLinkFrameworkRuntime Runtime =>
            provider.GetRequiredService<ZLinkFrameworkRuntime>();
        internal IZLinkSpotManager Manager => provider.GetRequiredService<IZLinkSpotManager>();
        internal SpotCloseFaultStore Store => store;
        internal RelocatableUserSpotTracker Tracker => tracker;

        internal async Task WaitForPeerAsync(RelocatableSpotHost peer, CancellationToken ct)
        {
            var targetRid = peer.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node.RoutingId;
            await foreach (
                var observed in provider
                    .GetRequiredService<IZLinkRouteMeshRuntime>()
                    .ObserveAsync(SpotCloseHost.MeshName, ct)
            )
            {
                if (
                    observed.Status.Peers.Any(status =>
                        status.NodeRid == targetRid && status.State == ZLinkPeerState.Ready
                    )
                )
                    return;
            }
            throw new InvalidOperationException("Peer did not become ready.");
        }

        public async ValueTask DisposeAsync()
        {
            await hosted.StopAsync(CancellationToken.None);
            await provider.DisposeAsync();
        }
    }

    private sealed class RelocatableUserSpotTracker
    {
        internal bool HoldNextSend { get; set; }
        internal ConcurrentQueue<int> ObservedState { get; } = new();
        internal bool HoldInitialize { get; set; }
        internal Exception? InitializationFailure { get; set; }
        internal int Initializations;
        internal TaskCompletionSource<ZLinkSpotActivation> SendEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseSend { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource InitializeEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseInitialize { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ConcurrentQueue<string> Executed { get; } = new();
    }

    [ZLinkPacket("relocatable-user-spot-message")]
    private sealed record RelocatableUserSpotMessage(string Marker);

    private sealed class RelocatableEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() { }
    }

    private sealed class RelocatableUserSpot(
        IZLinkSpotContext context,
        RelocatableUserSpotTracker tracker
    ) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
        internal RelocatableUserSpotTracker Tracker { get; } = tracker;
        internal byte State { get; set; }

        public void Configure() { }

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Tracker.Initializations);
            if (Tracker.HoldInitialize)
            {
                Tracker.InitializeEntered.TrySetResult();
                await Tracker.ReleaseInitialize.Task.WaitAsync(cancellationToken);
            }
            if (Tracker.InitializationFailure is { } failure)
                throw failure;
        }
    }

    private sealed class RelocatableUserSpotAdapter
        : IZLinkSpotRelocationAdapter<RelocatableUserSpot>
    {
        public ValueTask<byte[]> CaptureAsync(
            RelocatableUserSpot spot,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new[] { spot.State });

        public ValueTask RestoreAsync(
            RelocatableUserSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = payload.Span[0];
            return ValueTask.CompletedTask;
        }
    }

    [ZLinkPacket("relocatable-user-spot-request")]
    private sealed record RelocatableUserSpotRequest(string Marker);

    private sealed class RelocatableUserSpotRequestHandler
        : IZLinkSpotRequestHandler<
            RelocatableUserSpot,
            RelocatableUserSpotRequest,
            RelocatableUserSpotMessage
        >
    {
        public ValueTask<RelocatableUserSpotMessage> HandleAsync(
            RelocatableUserSpot spot,
            IZLinkMessageContext context,
            RelocatableUserSpotRequest request,
            CancellationToken cancellationToken
        )
        {
            spot.Tracker.Executed.Enqueue(request.Marker);
            return ValueTask.FromResult(new RelocatableUserSpotMessage(request.Marker));
        }
    }

    private sealed class RelocatableUserSpotMessageHandler
        : IZLinkSpotPacketHandler<RelocatableUserSpot, RelocatableUserSpotMessage>
    {
        public async ValueTask HandleAsync(
            RelocatableUserSpot spot,
            IZLinkMessageContext context,
            RelocatableUserSpotMessage message,
            CancellationToken cancellationToken
        )
        {
            if (spot.Tracker.HoldNextSend)
            {
                spot.State = 42;
                spot.Tracker.HoldNextSend = false;
                spot.Tracker.SendEntered.TrySetResult((ZLinkSpotActivation)spot.Context);
                await spot.Tracker.ReleaseSend.Task.WaitAsync(cancellationToken);
                return;
            }
            spot.Tracker.ObservedState.Enqueue(spot.State);
            spot.Tracker.Executed.Enqueue(message.Marker);
        }
    }

    private sealed class IngressClock : TimeProvider
    {
        private readonly DateTimeOffset _start = DateTimeOffset.UtcNow;
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Volatile.Read(ref _ticks);

        public override DateTimeOffset GetUtcNow() => _start.AddTicks(GetTimestamp());

        internal void Advance(TimeSpan elapsed) => Interlocked.Add(ref _ticks, elapsed.Ticks);
    }

    private sealed class IngressDrops : IDisposable
    {
        private readonly BlockingDiagnosticLogger<ZLinkManagedMeshNode> _logger = new(
            "unused",
            _ => true
        );
        private readonly MeterListener _listener = new();
        private readonly ConcurrentQueue<string> _reasons = new();
        private long _requestDrops;

        internal IngressDrops(ZLinkManagedMeshNode target)
        {
            var options = new ZLinkDispatchOptionsModel();
            options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Errors);
            target.SetLogicalMulticastDispatchErrors(
                new ZLinkDispatchErrorReporter(options, _logger),
                MeshName
            );
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "zlink.mesh_node.messages.dropped")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>(
                (_, value, tags, _) =>
                {
                    var fields = tags.ToArray();
                    if (
                        fields.Any(tag => tag.Key == "mesh_name" && Equals(tag.Value, MeshName))
                        && fields.Any(tag => tag.Key == "surface" && Equals(tag.Value, "spot"))
                    )
                    {
                        var kind = fields.Single(tag => tag.Key == "message_kind").Value;
                        if (Equals(kind, "request"))
                            Interlocked.Add(ref _requestDrops, value);
                        if (value == 1 && Equals(kind, "send"))
                            _reasons.Enqueue(
                                (string)fields.Single(tag => tag.Key == "reason").Value!
                            );
                    }
                }
            );
            _listener.Start();
        }

        internal void AssertNoRequestDrops() =>
            Assert.Equal(0, Interlocked.Read(ref _requestDrops));

        internal async Task AssertRequestReportedAsync()
        {
            await WaitUntilAsync(() => _logger.Entries.Count == 1);
            var message = Assert.Single(_logger.Entries).Message;
            Assert.Contains("zlink.dispatch_error", message, StringComparison.Ordinal);
            Assert.Contains("action=reply_error", message, StringComparison.Ordinal);
            Assert.Contains("kind=request", message, StringComparison.Ordinal);
            AssertNoRequestDrops();
        }

        internal async Task AssertDroppedAsync(int count)
        {
            await WaitUntilAsync(() =>
                _reasons.Count >= count
                && _logger.Entries.Count(entry =>
                    entry.Message.Contains("action=drop", StringComparison.Ordinal)
                ) >= count
            );
            AssertNoRequestDrops();
            Assert.Equal(count, _reasons.Count);
            Assert.All(_reasons, value => Assert.Equal("stale_target", value));
            var dropped = _logger
                .Entries.Where(entry =>
                    entry.Message.Contains("action=drop", StringComparison.Ordinal)
                )
                .ToArray();
            Assert.Equal(count, dropped.Length);
            Assert.All(
                dropped,
                entry =>
                {
                    Assert.Contains(
                        "zlink.dispatch_error",
                        entry.Message,
                        StringComparison.Ordinal
                    );
                    Assert.Contains("action=drop", entry.Message, StringComparison.Ordinal);
                    Assert.Contains("surface=spot", entry.Message, StringComparison.Ordinal);
                    Assert.Contains("reason=stale_target", entry.Message, StringComparison.Ordinal);
                }
            );
        }

        public void Dispose()
        {
            _listener.Dispose();
            _logger.Dispose();
        }
    }

    private sealed class StagingTargetStub(string expectedSpotId, ulong expectedGeneration)
        : ICanonicalRelocationTarget
    {
        private TaskCompletionSource<bool> _decision = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal ConcurrentQueue<SpotRelocationIngress> Requests { get; } = new();
        internal ConcurrentQueue<SpotRelocationIngress> Confirmations { get; } = new();
        internal ConcurrentQueue<CancellationToken> Reads { get; } = new();
        internal Func<SpotRelocationIngress, Func<Task<bool>>?>? OnConfirmLookup { get; set; }

        internal void Complete(bool accepted) => _decision.TrySetResult(accepted);

        internal void ResetDecision() =>
            _decision = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Func<Task<bool>>? ConfirmSpotIngress(
            SpotRelocationIngress request,
            CancellationToken cancellationToken
        )
        {
            Reads.Enqueue(cancellationToken);
            Requests.Enqueue(request);
            if (OnConfirmLookup is { } lookup)
            {
                var confirm = lookup(request);
                return confirm is null
                    ? null
                    : async () =>
                    {
                        Confirmations.Enqueue(request);
                        return await confirm().ConfigureAwait(false);
                    };
            }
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
