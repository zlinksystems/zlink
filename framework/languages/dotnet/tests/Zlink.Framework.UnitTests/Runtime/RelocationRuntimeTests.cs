using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Configuration.Builders;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Timers;
using Zlink.Framework.UnitTests.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class RelocationRuntimeTests
{
    [Fact]
    public void Aggregate_spot_authority_is_projected_to_target_after_source_payload_is_sealed()
    {
        var sourceNode = RoutingId.FromHex("0a0b");
        var targetNode = RoutingId.FromHex("0c0d");
        var sourceBytes = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                "Game.Room",
                "spot",
                "source-owner",
                3,
                "mesh",
                sourceNode,
                4
            )
        );
        var sealedBytes = sourceBytes.ToArray();

        var committedBytes = ZLinkAggregateParticipantPayload.Commit(
            ZLinkPlacementObjectKind.UserSpot,
            ZLinkAuthorityGenerationTransition.NewOwner,
            sealedBytes,
            new ZLinkLocationOwnerToken("target-owner", 5),
            new ZLinkMeshNodeDescriptorKey("mesh", targetNode),
            8
        );

        Assert.Equal(sourceBytes, sealedBytes);
        Assert.True(
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(sealedBytes, out var sealedAuthority)
        );
        Assert.Equal("source-owner", sealedAuthority.OwnerId);
        Assert.Equal(sourceNode, sealedAuthority.NodeRid);
        Assert.True(
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(committedBytes, out var committedAuthority)
        );
        Assert.Equal("target-owner", committedAuthority.OwnerId);
        Assert.Equal(5UL, committedAuthority.OwnerLeaseGeneration);
        Assert.Equal(targetNode, committedAuthority.NodeRid);
        Assert.Equal(8UL, committedAuthority.NodeGeneration);
    }

    [Fact]
    public void Target_generation_is_the_first_store_publication_result()
    {
        var stage = CreateTargetStageForHeldJournal();
        var spot = stage.SpotParticipant;
        Assert.Equal(2UL, stage.TargetAuthorityOwnerGeneration);

        stage.RememberAuthorityPublication([new(spot.AuthorityKey, PublishedAuthority(spot, 9))]);
        Assert.Equal(9UL, stage.TargetAuthorityOwnerGeneration);
        Assert.Equal(9UL, stage.TargetAuthorityOwnerGenerationFor(spot));

        // The Store result that published the target owns the generation; a
        // later publication cannot replace it.
        stage.RememberAuthorityPublication([new(spot.AuthorityKey, PublishedAuthority(spot, 10))]);
        Assert.Equal(9UL, stage.TargetAuthorityOwnerGeneration);

        static ZLinkAuthoritySnapshot PublishedAuthority(
            ZLinkRelocationParticipantEnvelope participant,
            ulong authorityOwnerGeneration
        ) =>
            new(
                "v-published",
                ReadOnlyMemory<byte>.Empty,
                participant.ObjectGeneration,
                authorityOwnerGeneration,
                "target-owner",
                1,
                new ZLinkPlacementAllocation(
                    ZLinkPlacementAllocationState.Active,
                    participant.ObjectKind,
                    "Game.Room",
                    new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target")),
                    1,
                    new ZLinkCapacityVector(0, 1, null)
                ),
                null,
                DateTimeOffset.UnixEpoch
            );
    }

    [Fact]
    public async Task Concurrent_target_stages_share_reconciliation_scheduling_without_failure()
    {
        const int callers = 8;
        const int rounds = 64;
        using var services = CreateRuntimeServices();
        var runtime = CreateBareRuntime(services);
        var registration = new ZLinkFrameworkRegistration();
        ZLinkSpotRetireTargetRuntime target = null!;
        var failures = new ConcurrentQueue<Exception>();
        using var barrier = new Barrier(callers + 1);
        var workers = Enumerable
            .Range(0, callers)
            .Select(_ =>
                Task.Factory.StartNew(
                    () =>
                    {
                        for (var round = 0; round < rounds; round++)
                        {
                            barrier.SignalAndWait();
                            var error = Record.Exception(target.ScheduleReconciliation);
                            if (error is not null)
                                failures.Enqueue(error);
                            barrier.SignalAndWait();
                        }
                    },
                    CancellationToken.None,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default
                )
            )
            .ToArray();
        for (var round = 0; round < rounds; round++)
        {
            target = new ZLinkSpotRetireTargetRuntime(services, runtime, registration);
            barrier.SignalAndWait();
            barrier.SignalAndWait();
        }
        await Task.WhenAll(workers);
        Assert.Empty(failures);
    }

    [Fact]
    public async Task Scheduled_reconciliation_runs_before_the_polling_interval_elapses()
    {
        using var services = CreateRuntimeServices();
        var runtime = CreateBareRuntime(services);
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var time = new ControllableTimeProvider();
            var registration = new ZLinkFrameworkRegistration { TimeProvider = time };
            registration.Locations.UseInMemoryStores = true;
            registration.Locations.Options.PollingInterval = TimeSpan.FromMinutes(5);
            var target = new ZLinkSpotRetireTargetRuntime(services, runtime, registration);

            // The initial schedule also wakes the first polling wait. Observe
            // the next wait so that both initial passes finish before tracking
            // the stage whose removal must require a new schedule.
            var idle = time.WaitForNextTimerAsync(
                registration.Locations.Options.PollingInterval,
                occurrences: 2
            );
            Assert.True(TrackExpiredPublishedStage(target));
            target.ScheduleReconciliation();
            await idle.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, target.ActiveStageCount);

            // A stage tracked after that pass is removed only by a later pass,
            // so only the schedule wake can run it before the interval elapses.
            Assert.True(TrackExpiredPublishedStage(target));
            Assert.Equal(1, target.ActiveStageCount);
            var reconciled = time.WaitForNextTimerAsync(
                registration.Locations.Options.PollingInterval
            );
            target.ScheduleReconciliation();
            await reconciled.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, target.ActiveStageCount);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }

        static bool TrackExpiredPublishedStage(ZLinkSpotRetireTargetRuntime target)
        {
            var envelope = CreateEnvelope() with { AggregateId = Guid.NewGuid() };
            var stage = CreateTargetStageForHeldJournal() with
            {
                Envelope = envelope,
                ExpiresAt = TimeSpan.Zero,
            };
            Volatile.Write(ref stage.Published, 1);
            stage.Terminal.SetResult();
            Volatile.Write(ref stage.SessionRoutesConverged, 1);
            return target.TryTrackStage(
                new ZLinkAggregateFence(envelope.AggregateId, envelope.AggregateGeneration),
                stage
            );
        }
    }

    [Fact]
    public void Target_observation_accepts_only_byte_exact_steady_authority()
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var participant = Assert.Single(stage.Envelope.Participants) with
        {
            RecoveryPayload = CanonicalFixtureRecovery(),
        };
        var target = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target"));
        var owner = new ZLinkLocationOwnerToken("target-owner", 1);
        var authorityPayload = CanonicalFixtureAuthorityPayload();
        var payload = ZLinkAggregateParticipantPayload.Commit(
            participant.ObjectKind,
            ZLinkAuthorityGenerationTransition.NewOwner,
            authorityPayload,
            owner,
            target,
            1
        );
        var snapshot = new ZLinkAuthoritySnapshot(
            "v-steady",
            payload,
            participant.ObjectGeneration,
            checked(participant.AuthorityOwnerGeneration + 1),
            owner.OwnerId,
            owner.LeaseGeneration,
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                participant.ObjectKind,
                "Game.Room",
                target,
                1,
                new ZLinkCapacityVector(0, 1, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );

        Assert.True(
            ZLinkAggregateRelocationCoordinator.IsExactNormalizedTargetAuthority(
                snapshot,
                participant,
                target,
                1,
                owner
            )
        );
    }

    [Fact]
    public void Target_observation_rejects_corrupt_steady_authority()
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var participant = Assert.Single(stage.Envelope.Participants) with
        {
            RecoveryPayload = CanonicalFixtureRecovery(),
        };
        var target = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target"));
        var owner = new ZLinkLocationOwnerToken("target-owner", 1);
        var authorityPayload = CanonicalFixtureAuthorityPayload();
        var payload = ZLinkAggregateParticipantPayload.Commit(
            participant.ObjectKind,
            ZLinkAuthorityGenerationTransition.NewOwner,
            authorityPayload,
            owner,
            target,
            1
        );
        payload[^1] ^= 0x01;
        var snapshot = new ZLinkAuthoritySnapshot(
            "v-corrupt",
            payload,
            participant.ObjectGeneration,
            checked(participant.AuthorityOwnerGeneration + 1),
            owner.OwnerId,
            owner.LeaseGeneration,
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                participant.ObjectKind,
                "Game.Room",
                target,
                1,
                new ZLinkCapacityVector(0, 1, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );

        Assert.False(
            ZLinkAggregateRelocationCoordinator.IsExactNormalizedTargetAuthority(
                snapshot,
                participant,
                target,
                1,
                owner
            )
        );
    }

    [Fact]
    public void TargetStage_UsesEachActorsPreparedAuthorityGeneration()
    {
        var stage = CreateTargetStageForHeldJournal() with
        {
            ActorTargetAuthorityOwnerGenerations = new Dictionary<ZLinkActorId, ulong>
            {
                [ZLinkActorId.FromBoundary("actor-a", "actorId")] = 41,
                [ZLinkActorId.FromBoundary("actor-b", "actorId")] = 73,
            },
        };

        Assert.Equal(41UL, stage.TargetActorAuthorityOwnerGeneration("actor-a"));
        Assert.Equal(73UL, stage.TargetActorAuthorityOwnerGeneration("actor-b"));
    }

    [Fact]
    public void CanonicalRelocationEnvelopeProjectsSavedWorkAndTimers()
    {
        var logical = ReadCanonicalRelocationGolden();

        var envelope = ZLinkRelocationEnvelopeCodec.DecodeOwned(
            logical,
            expectedStream: GeneratedRelocationCodecConformanceTests.LogicalGoldenManifest
        );

        Assert.Equal(logical, ZLinkRelocationEnvelopeCodec.Encode(envelope));
        Assert.Collection(
            envelope.Participants,
            participant => Assert.Equal<ulong>(1, participant.CanonicalParticipantId),
            participant => Assert.Equal<ulong>(2, participant.CanonicalParticipantId),
            participant => Assert.Equal<ulong>(3, participant.CanonicalParticipantId)
        );

        var savedWorkParticipant = Assert.Single(
            envelope.Participants,
            static participant => participant.CanonicalParticipantId == 2
        );
        var savedWork = Assert.Single(savedWorkParticipant.AcceptedJobs);
        Assert.Equal<ulong>(1, savedWork.AcceptedSequence);
        Assert.NotEmpty(savedWork.Payload.ToArray());
        var timerParticipant = Assert.Single(
            envelope.Participants,
            static participant => participant.CanonicalParticipantId == 3
        );
        var timer = Assert.Single(timerParticipant.LogicalTimers);
        Assert.Equal("heartbeat", timer.TimerId);
        Assert.Equal(1_000, timer.PeriodMilliseconds);
        Assert.Equal(1_760_000_000_000, timer.DueUnixTimeMilliseconds);
        Assert.True(timer.Payload.IsEmpty);
        var canonicalTimer = Assert.IsType<ZLinkCanonicalLogicalTimer>(timer.CanonicalTimer);
        Assert.Equal("HeartbeatTimer", canonicalTimer.HandlerType);
        Assert.Equal((byte)ZLinkTimerOverrunPolicy.SkipLateTicks, canonicalTimer.OverrunPolicy);
        Assert.Equal<ulong>(4, canonicalTimer.LastCompletedDeliveryIndex);
        Assert.Equal<ulong>(5, canonicalTimer.LastCompletedScheduledIndex);
        var pendingTick = Assert.IsType<ZLinkCanonicalPendingTimerTick>(canonicalTimer.PendingTick);
        Assert.Equal<ulong>(2, pendingTick.AcceptedSequence);
        Assert.Equal<ulong>(5, pendingTick.DeliveryIndex);
        Assert.Equal<ulong>(6, pendingTick.ScheduledIndex);
        Assert.Equal<ulong>(1, pendingTick.SkippedTicks);
        Assert.True(savedWorkParticipant.CompletionPayload.IsEmpty);
        Assert.True(timerParticipant.CompletionPayload.IsEmpty);
        var stateOnlyParticipant = Assert.Single(
            envelope.Participants,
            static participant => participant.CanonicalParticipantId == 1
        );
        Assert.Empty(stateOnlyParticipant.AcceptedJobs);
        Assert.Empty(stateOnlyParticipant.LogicalTimers);
        Assert.True(stateOnlyParticipant.CompletionPayload.IsEmpty);
    }

    [Theory]
    [InlineData(ZLinkTimerOverrunPolicy.SkipLateTicks, 0, 1)]
    [InlineData(ZLinkTimerOverrunPolicy.CatchUpBounded, 7, 7)]
    [InlineData(ZLinkTimerOverrunPolicy.DelayNextTick, -3, 1)]
    public void CanonicalRelocationTimerNormalizesOnlyIgnoredCatchUpBounds(
        ZLinkTimerOverrunPolicy policy,
        int configuredBound,
        int expectedBound
    )
    {
        var logicalTimer = ZLinkSpotTimerRelocationCodec.Encode(
            new ZLinkSpotLogicalTimerSnapshot(
                typeof(RelocationRuntimeTests),
                typeof(RelocationRuntimeTests),
                new ZLinkTimerLogicalSnapshot(
                    "timer",
                    TimeSpan.FromSeconds(1),
                    new ZLinkTimerOptions
                    {
                        OverrunPolicy = policy,
                        MaxCatchUpTicks = configuredBound,
                    },
                    DateTimeOffset.FromUnixTimeMilliseconds(1_000),
                    2,
                    3,
                    DateTimeOffset.FromUnixTimeMilliseconds(2_000),
                    null
                )
            )
        );
        var inventory = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                    ZLinkPlacementObjectKind.UserSpot,
                    1,
                    1,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    [logicalTimer]
                ),
            ]
        );

        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            inventory,
            "spot",
            nameof(RelocationRuntimeTests),
            RoutingId.From("target"),
            1
        );
        var transported = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);
        var transportedTimer = Assert.Single(Assert.Single(transported.Participants).LogicalTimers);
        var canonicalTimer = Assert.IsType<ZLinkCanonicalLogicalTimer>(
            transportedTimer.CanonicalTimer
        );
        var restored = ZLinkSpotTimerRelocationCodec.Decode(
            transportedTimer,
            typeof(RelocationRuntimeTests)
        );

        Assert.Equal((byte)policy, canonicalTimer.OverrunPolicy);
        Assert.Equal((ulong)expectedBound, canonicalTimer.MaxCatchUpTicks);
        Assert.Equal(policy, restored.Timer.Options.OverrunPolicy);
        Assert.Equal(expectedBound, restored.Timer.Options.MaxCatchUpTicks);
    }

    [Fact]
    public void CanonicalRelocationEnvelopeRejectsTrailingAndTruncatedRecordBytes()
    {
        var logical = ReadCanonicalRelocationGolden();
        var trailing = logical.Append((byte)0).ToArray();
        var truncated = logical[..^1];

        var extra = Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                trailing,
                expectedStream: GeneratedRelocationCodecConformanceTests.LogicalGoldenManifest
            )
        );
        Assert.Contains(
            "relocation-stream-trailing-bytes",
            extra.Message,
            StringComparison.Ordinal
        );
        var failure = Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                truncated,
                expectedStream: GeneratedRelocationCodecConformanceTests.LogicalGoldenManifest
            )
        );
        Assert.Contains("relocation-record-incomplete", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ProductionSpotWriterCreatesCanonicalInitialRoot()
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "mesh",
            "Ping"
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, new { Value = 1 }, typeof(object), null);
        byte[] journal;
        using (
            var received = new ZLinkBackendRouteReceived(
                parts,
                RoutingId.From("source"),
                "caller",
                7,
                static _ => SubmitResult.Ok,
                operationId: new MeshOperationId(1, 7),
                targetNodeGeneration: 3,
                authorityOwnerGeneration: 4,
                ownerLeaseGeneration: 5,
                sourceNodeGeneration: 2,
                requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                    "caller-owner",
                    6,
                    RoutingId.From("source"),
                    2
                )
            )
        )
            journal = ZLinkSpotAcceptedJournal.Encode(received, 7);
        var job = new ZLinkRelocationQueuedJob(1, journal)
        {
            RequestSource = new ZLinkCanonicalRequestSourceFence(
                "caller-owner",
                6,
                RoutingId.From("source").ToHex(),
                2
            ),
        };
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                ZLinkPlacementObjectKind.UserSpot,
                10,
                11,
                "42",
                "SpotType",
                new byte[] { 9 },
                ReadOnlyMemory<byte>.Empty
            )
        );
        var source = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                    ZLinkPlacementObjectKind.UserSpot,
                    10,
                    11,
                    new byte[] { 1 },
                    [job],
                    [],
                    RecoveryPayload: recovery
                ),
            ]
        );

        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            source,
            "spot",
            "SpotType",
            RoutingId.From("target"),
            12
        );

        Assert.False(canonical.CanonicalLogicalStream.IsEmpty);
        var restored = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);
        var request = Assert.Single(restored.Participants[0].AcceptedJobs).CanonicalRequest;
        Assert.NotNull(request);
        Assert.Equal("caller-owner", request!.Source.OwnerId);
        Assert.Equal("Ping", request.ApplicationPayload.PacketName);
        Assert.Equal(new byte[] { 1 }, restored.Participants[0].ApplicationState.ToArray());
        Assert.True(restored.Participants[0].RecoveryPayload.IsEmpty);
    }

    [Fact]
    public void CanonicalSpotWriterPreservesMemberActorAcceptedJournal()
    {
        var requestSource = new ZLinkServiceWireCodec.RequestSourceFence(
            "caller-owner",
            6,
            RoutingId.From("caller"),
            7
        );
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Send,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.None,
                default,
                "ActorPing",
                ZlinkStreamMetadata.Empty
            )
        );
        var sourceActor = new ZLinkBackendActorRef(RoutingId.From("source"), "actor-1", 42);
        var frame = new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            requestSource.NodeRid.ToBytes().ToArray(),
            [],
            1,
            0,
            header.ToArray(),
            [9],
            0,
            new ZLinkBackendActorRouteContext(new MeshOperationId(1, 2), 0, 3, 4, 5),
            requestSource.NodeGeneration,
            requestSource
        );
        var actorJob = new ZLinkRelocationQueuedJob(
            1,
            ZLinkCanonicalActorAcceptedJournal.Encode(
                new ZLinkActorAcceptedRecord(frame, requestSource),
                sourceActor
            )
        );
        var source = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                    ZLinkPlacementObjectKind.UserSpot,
                    10,
                    11,
                    new byte[] { 1 },
                    [],
                    []
                ),
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor-1"),
                    ZLinkPlacementObjectKind.Actor,
                    42,
                    12,
                    new byte[] { 2 },
                    [actorJob],
                    []
                ),
            ]
        );

        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            source,
            "spot",
            "SpotType",
            RoutingId.From("target"),
            12
        );
        var restored = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);
        var actor = restored.Participants.Single(static participant =>
            participant.CanonicalParticipantId == 1
        );
        var restoredJob = Assert.Single(actor.AcceptedJobs);

        Assert.NotNull(restoredJob.CanonicalRequest);
        Assert.Equal(
            sourceActor,
            ZLinkCanonicalActorAcceptedJournal
                .Decode(restoredJob.RequireFrozenRecord(), 1)
                .TargetActor
        );
    }

    [Fact]
    public void CanonicalEnvelopeDoesNotSerializePrivateParticipantRecovery()
    {
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                ZLinkPlacementObjectKind.UserSpot,
                10,
                11,
                "42",
                "SpotType",
                new byte[] { 9 },
                ReadOnlyMemory<byte>.Empty
            )
        );
        recovery[0] ^= 0xff;
        var source = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                    ZLinkPlacementObjectKind.UserSpot,
                    10,
                    11,
                    new byte[] { 1 },
                    [],
                    [],
                    RecoveryPayload: recovery
                ),
            ]
        );

        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            source,
            "spot",
            "SpotType",
            RoutingId.From("target"),
            12
        );
        var restored = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);

        Assert.True(Assert.Single(restored.Participants).RecoveryPayload.IsEmpty);
    }

    [Fact]
    public void CanonicalSavedWorkRejectsDuplicateOperationWithinExactSourceFence()
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "mesh",
            "Ping"
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(header, new { Value = 1 }, typeof(object), null);
        byte[] journal;
        using (
            var received = new ZLinkBackendRouteReceived(
                parts,
                RoutingId.From("source"),
                "caller",
                7,
                static _ => SubmitResult.Ok,
                operationId: new MeshOperationId(1, 7),
                targetNodeGeneration: 3,
                authorityOwnerGeneration: 4,
                ownerLeaseGeneration: 5,
                sourceNodeGeneration: 2,
                requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                    "caller-owner",
                    6,
                    RoutingId.From("source"),
                    2
                )
            )
        )
            journal = ZLinkSpotAcceptedJournal.Encode(received, 7);
        var sourceFence = new ZLinkCanonicalRequestSourceFence(
            "caller-owner",
            6,
            RoutingId.From("source").ToHex(),
            2
        );
        var source = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("spot"),
                    ZLinkPlacementObjectKind.UserSpot,
                    10,
                    11,
                    new byte[] { 1 },
                    [
                        new ZLinkRelocationQueuedJob(1, journal) { RequestSource = sourceFence },
                        new ZLinkRelocationQueuedJob(2, journal) { RequestSource = sourceFence },
                    ],
                    []
                ),
            ]
        );

        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalSpotRelocationWriter.CreateInitial(
                source,
                "spot",
                "SpotType",
                RoutingId.From("target"),
                12
            )
        );
    }

    [Fact]
    public void CanonicalRelocationEnvelopeRejectsInvalidUtf8Identity()
    {
        var logical = ReadCanonicalRelocationGolden();
        var objectIdentityStart = logical.AsSpan().IndexOf("room"u8);
        Assert.True(objectIdentityStart > 0);
        logical[objectIdentityStart] = 0xff;

        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                logical,
                expectedStream: GeneratedRelocationCodecConformanceTests.LogicalGoldenManifest
            )
        );
    }

    private static byte[] ReadCanonicalRelocationGolden() =>
        GeneratedRelocationCodecConformanceTests.ReadLogicalGolden();

    [Fact]
    public void ActorRelocationAuthorityPhase_PreservesStoredRouteAndHidesIngress()
    {
        var application = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "player",
                "actor-1",
                "spot-1",
                5,
                ZLinkSpotKind.User,
                "owner-target",
                3,
                "play",
                RoutingId.From("target-node"),
                9
            )
        );
        var route = new ZLinkRemoteActorBoundSessionRoute(
            RoutingId.From("session-node"),
            RoutingId.From("session-rid"),
            "binding-token",
            4,
            7,
            11,
            "play",
            9,
            3,
            3,
            19
        );
        var relocationId = Guid.NewGuid();
        var encoded = ZLinkActorRelocationAuthorityPayloadCodec.Encode(
            new ZLinkActorRelocationAuthorityPayload(
                relocationId,
                ZLinkActorRelocationAuthorityPhase.Completed,
                route,
                application
            )
        );

        Assert.Equal((ushort)5, BinaryPrimitives.ReadUInt16LittleEndian(encoded.AsSpan(4)));
        Assert.True(ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(encoded, out var decoded));
        Assert.Equal(relocationId, decoded.RelocationId);
        Assert.Equal(ZLinkActorRelocationAuthorityPhase.Completed, decoded.Phase);
        Assert.Equal(route, decoded.BoundSessionRoute);
        Assert.False(ZLinkActorAuthorityPayloadCodec.TryDecode(encoded, out _));
        Assert.True(ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(encoded, out var actor));
        Assert.Equal("actor-1", actor.ActorId);

        var steady = ZLinkActorRelocationAuthorityPayloadCodec.Encode(
            decoded with
            {
                Phase = ZLinkActorRelocationAuthorityPhase.Steady,
            }
        );
        Assert.True(ZLinkActorAuthorityPayloadCodec.TryDecode(steady, out var visible));
        Assert.Equal("actor-1", visible.ActorId);

        var obsoleteCounters = new byte[encoded.Length + 3 * sizeof(uint)];
        encoded.AsSpan(0, encoded.Length - sizeof(uint)).CopyTo(obsoleteCounters);
        BinaryPrimitives.WriteUInt32LittleEndian(
            obsoleteCounters.AsSpan(obsoleteCounters.Length - sizeof(uint)),
            ZLinkCrc32C.Compute(obsoleteCounters.AsSpan(0, obsoleteCounters.Length - sizeof(uint)))
        );
        Assert.False(ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(obsoleteCounters, out _));

        encoded[^1] ^= 0xff;
        Assert.False(ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(encoded, out _));
    }

    [Fact]
    public void ActorRelocationRequiresLocationRuntimeBeforeAuthorityPublication()
    {
        var error = Assert.Throws<ZLinkFrameworkException>(() =>
            Zlink.Framework.Runtime.Host.ZLinkFrameworkRuntime.RequireActorRelocationLocationLifecycle(
                lifecycle: null,
                actorId: "actor-1"
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
    }

    [Fact]
    public void LocationOptionsDoNotExposeRelocationSpecificQuotaSettings()
    {
        var names = typeof(ZLinkLocationOptions)
            .GetProperties()
            .Select(static property => property.Name)
            .ToHashSet(StringComparer.Ordinal);

        Assert.DoesNotContain("MaxActiveOutboundRelocations", names);
        Assert.DoesNotContain("MaxActiveInboundRelocations", names);
        Assert.DoesNotContain("MaxConcurrentRelocationCaptures", names);
        Assert.DoesNotContain("MaxConcurrentRelocationRestores", names);
        Assert.DoesNotContain("MaxRelocationPayloadInFlightBytes", names);
    }

    [Fact]
    public void SpotStageIdempotencyDigestIncludesSourceFenceAndActorPayload()
    {
        var request = new ZLinkCanonicalSpotStageContext(
            Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            7,
            11,
            "play",
            RoutingId.From("source").ToHex(),
            3,
            "source-owner",
            5,
            RoutingId.From("target").ToHex(),
            4,
            "target-owner",
            6,
            "spot-1",
            "room",
            false,
            "root-1",
            17,
            [new ZLinkCanonicalSpotActorDescriptor("actor-1", "player", new byte[] { 1, 2, 3 })]
        );
        var digest = ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(request);

        Assert.Equal(digest, ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(request));
        Assert.False(
            digest.SequenceEqual(
                ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(
                    request with
                    {
                        SourceOwnerLeaseGeneration = 8,
                    }
                )
            )
        );
        Assert.False(
            digest.SequenceEqual(
                ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(
                    request with
                    {
                        TargetAttemptGeneration = 12,
                    }
                )
            )
        );
        Assert.False(
            digest.SequenceEqual(
                ZLinkSpotRetireTargetRuntime.ComputeStageRequestDigest(
                    request with
                    {
                        Actors =
                        [
                            request.Actors[0] with
                            {
                                AuthorityPayload = new byte[] { 1, 2, 4 },
                            },
                        ],
                    }
                )
            )
        );
    }

    [Fact]
    public async Task CanonicalTargetStagingKeepsSourceCasRecoveryOutsideThePublishedRoot()
    {
        var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
        var key = Assert.Single(stage.Envelope.Participants).AuthorityKey;
        var source = candidate.Authorities[0].Snapshot with
        {
            StoreVersion = "source-cas-version",
            Payload = CanonicalFixtureAuthorityPayload(),
            AuthorityOwnerGeneration = stage.SourceAuthorityOwnerGeneration,
        };
        var store = new RecordingAuthorityStore();
        store.Seed(key, source);
        var request = new ZLinkCanonicalSpotStageContext(
            stage.Envelope.AggregateId,
            1,
            1,
            "mesh",
            stage.SourceNodeRid.ToHex(),
            1,
            "source-owner",
            1,
            RoutingId.From("target").ToHex(),
            1,
            "target-owner",
            1,
            "room",
            "Game.Room",
            false,
            "",
            37,
            []
        );

        var (envelope, recoveries) =
            await ZLinkSpotRetireTargetRuntime.BindCanonicalAuthorityInventoryAsync(
                store,
                candidate.Envelope,
                request,
                CancellationToken.None
            );
        Assert.True(Assert.Single(envelope.Participants).RecoveryPayload.IsEmpty);
        var recovery = ZLinkCanonicalParticipantRecoveryCodec.Decode(recoveries[key].Span);
        Assert.Equal(source.StoreVersion, recovery.ExpectedStoreVersion);
        Assert.Equal(source.AuthorityOwnerGeneration, recovery.AuthorityOwnerGeneration);
        Assert.Equal(source.Payload.ToArray(), recovery.AuthorityPayload.ToArray());
    }

    [Theory]
    [InlineData(false, 1UL)]
    [InlineData(false, 2UL)]
    [InlineData(true, 1UL)]
    public async Task SourceObservesTargetRelocationOrNormalizedAuthority(
        bool normalized,
        ulong targetAttemptGeneration
    )
    {
        var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
        var participant = Assert.Single(stage.Envelope.Participants) with
        {
            RecoveryPayload = CanonicalFixtureRecovery(),
        };
        var snapshot = candidate.Authorities[0].Snapshot;
        snapshot = snapshot with
        {
            Relocation = snapshot.Relocation! with
            {
                Target = snapshot.Relocation.Target! with
                {
                    AttemptGeneration = targetAttemptGeneration,
                },
            },
        };
        var descriptor = snapshot.Allocation.Descriptor;
        var owner = new ZLinkLocationOwnerToken(snapshot.OwnerId, snapshot.OwnerLeaseGeneration);
        if (normalized)
            snapshot = snapshot with
            {
                Relocation = null,
                Payload = ZLinkAggregateParticipantPayload.Commit(
                    participant.ObjectKind,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    CanonicalFixtureAuthorityPayload(),
                    owner,
                    descriptor,
                    1
                ),
            };
        var store = new RecordingAuthorityStore();
        store.Seed(participant.AuthorityKey, snapshot);
        using var services = new ServiceCollection().BuildServiceProvider();
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            null!,
            new ZLinkFrameworkRegistration()
        );
        var sourcePublication = new ZLinkAggregateRelocationPublished(
            new ZLinkAggregateFence(stage.Envelope.AggregateId, 1),
            stage.Envelope with
            {
                Participants = [participant],
            }
        );
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1));

        Assert.Equal(
            stage.TargetAuthorityOwnerGeneration,
            await target.ReconcilePublishedAuthorityAsync(
                store,
                new ZLinkSpotRetireReservation(
                    new ZLinkSpotRetireInventory(
                        stage.SourceMeshName,
                        stage.SourceNodeRid,
                        stage.SourceNodeLifecycleGeneration,
                        stage.SourceOwner,
                        "room",
                        stage.StableType,
                        typeof(object),
                        false,
                        false,
                        participant.ObjectGeneration,
                        [],
                        []
                    ),
                    descriptor,
                    1,
                    new ZLinkCapacityVector(0, 0, null),
                    owner
                ),
                sourcePublication,
                targetAttemptGeneration,
                DateTimeOffset.UtcNow.AddMinutes(1),
                cancellation.Token
            )
        );
        Assert.Single(store.Events);
    }

    [Fact]
    public async Task SpotSourceKeepsTheAuthorityDecisionAfterAnIndeterminateRead()
    {
        var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
        var participant = Assert.Single(stage.Envelope.Participants);
        var snapshot = candidate.Authorities[0].Snapshot;
        var store = new RecordingAuthorityStore { ReadFailuresRemaining = 1 };
        store.Seed(participant.AuthorityKey, snapshot);
        using var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        registration.Locations.Options.PollingInterval = TimeSpan.FromMilliseconds(10);
        var target = new ZLinkSpotRetireTargetRuntime(services, null!, registration);
        var sourcePublication = new ZLinkAggregateRelocationPublished(
            new ZLinkAggregateFence(stage.Envelope.AggregateId, 1),
            stage.Envelope
        );
        var owner = new ZLinkLocationOwnerToken(snapshot.OwnerId, snapshot.OwnerLeaseGeneration);

        Assert.Equal(
            stage.TargetAuthorityOwnerGeneration,
            await target.ReconcilePublishedAuthorityAsync(
                store,
                new ZLinkSpotRetireReservation(
                    null!,
                    snapshot.Allocation.Descriptor,
                    snapshot.Allocation.DescriptorLifecycleGeneration,
                    new ZLinkCapacityVector(0, 0, null),
                    owner
                ),
                sourcePublication,
                stage.TargetAttemptGeneration,
                DateTimeOffset.UtcNow.AddMinutes(1),
                CancellationToken.None
            )
        );
        Assert.Equal(2, store.Events.Count);
    }

    [Fact]
    public async Task RepeatedReadyAcceptance_StartsOneCutoverWarning()
    {
        var stage = CreateTargetStageForHeldJournal();
        var warnings = 0;
        Task Warn()
        {
            Interlocked.Increment(ref warnings);
            return Task.CompletedTask;
        }

        await Task.WhenAll(
            Task.Run(() => stage.RunCanonicalCutoverWarningAsync(Warn)),
            Task.Run(() => stage.RunCanonicalCutoverWarningAsync(Warn))
        );
        await stage.RunCanonicalCutoverWarningAsync(Warn);
        Assert.Equal(1, warnings);
    }

    [Fact]
    public async Task ExpiryCleanupKeepsStageWhenAuthorityReadFails()
    {
        var stage = CreateTargetStageForHeldJournal();
        var removed = false;
        var aborted = false;

        await Assert.ThrowsAsync<IOException>(() =>
            ZLinkSpotRetireTargetRuntime
                .TryCleanupExpiredStageAsync(
                    stage,
                    _ => FailAuthorityRead(),
                    static _ => ValueTask.CompletedTask,
                    () => removed = true,
                    () =>
                    {
                        aborted = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => CancellationToken.None
                )
                .AsTask()
        );

        Assert.False(removed);
        Assert.False(aborted);

        static async ValueTask<bool> FailAuthorityRead()
        {
            await Task.Yield();
            throw new IOException("authority read failed");
        }
    }

    [Fact]
    public async Task ExpiryCleanupRetainsStageWhenCommitWinsAbortRace()
    {
        var stage = CreateTargetStageForHeldJournal();
        var removed = false;
        var aborted = false;
        var reads = 0;
        var released = false;
        var cleaned = await ZLinkSpotRetireTargetRuntime.TryCleanupExpiredStageAsync(
            stage,
            _ => ValueTask.FromResult(Interlocked.Increment(ref reads) == 1 && released),
            _ =>
            {
                released = true;
                return ValueTask.CompletedTask;
            },
            () => removed = true,
            () =>
            {
                aborted = true;
                return ValueTask.CompletedTask;
            },
            static () => CancellationToken.None
        );

        Assert.False(cleaned);
        Assert.False(removed);
        Assert.False(aborted);
        Assert.Equal(1, reads);
    }

    [Fact]
    public async Task ShutdownDrainWaitsForCapturedRequestDelivery()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            null!,
            new ZLinkFrameworkRegistration()
        );
        var stage = CreateTargetStageForHeldJournal();
        Volatile.Write(ref stage.AuthorityPublished, 1);
        var replay = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        stage.AdmissionDrainTask = replay.Task;
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        Assert.True(target.TryTrackStage(fence, stage));

        var drain = target.DrainTargetAttemptsAsync(CancellationToken.None).AsTask();
        try
        {
            Assert.False(drain.IsCompleted);
            var failure = new IOException("Captured request delivery failed.");
            replay.SetException(failure);
            Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => drain));
            Assert.Equal(1, target.ActiveStageCount);
        }
        finally
        {
            replay.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishAckLossRejectsAbortAndKeepsSourceSealedUntilTargetCompletion()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            null!,
            new ZLinkFrameworkRegistration()
        );
        var stage = CreateTargetStageForHeldJournal();
        Volatile.Write(ref stage.AuthorityPublished, 1);
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        Assert.True(target.TryTrackStage(fence, stage));

        var abort = await target.AbortInboundAsync(
            fence,
            stage.SourceNodeRid,
            CancellationToken.None
        );

        Assert.False(abort);
        Assert.Equal(1, target.ActiveStageCount);
        Assert.Equal(TargetStageAbortState.Staged, stage.AbortState);
        var sourceResumed = false;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkSpotRetireScheduler
                .ExecutePrecommitAbortAsync(
                    null,
                    () =>
                        ValueTask.FromException(
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                "committed target rejected abort",
                                ZLinkRetryAdvice.RetryAfterBackoff
                            )
                        ),
                    static () => ValueTask.CompletedTask,
                    () =>
                    {
                        sourceResumed = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => ValueTask.CompletedTask
                )
                .AsTask()
        );
        Assert.False(sourceResumed);

        target.CompleteStage(stage, TargetStageTerminalOutcome.Completed);
        Assert.Equal(0, target.ActiveStageCount);
        Assert.Equal(1, target.TerminalTombstoneCount);
    }

    [Fact]
    public async Task ExpiryCleanupRemovesOnlyTheDurableAbortWinner()
    {
        var stage = CreateTargetStageForHeldJournal();
        var removed = false;
        var aborted = false;

        var cleaned = await ZLinkSpotRetireTargetRuntime.TryCleanupExpiredStageAsync(
            stage,
            static _ => ValueTask.FromResult(false),
            static _ => ValueTask.CompletedTask,
            () => removed = true,
            () =>
            {
                aborted = true;
                return ValueTask.CompletedTask;
            },
            static () => CancellationToken.None
        );

        Assert.True(cleaned);
        Assert.True(removed);
        Assert.True(aborted);
    }

    [Fact]
    public async Task ExpiryCleanupDoesNotRemoveStageBeforeChildCleanupSucceeds()
    {
        var stage = CreateTargetStageForHeldJournal();
        var removed = false;

        await Assert.ThrowsAsync<IOException>(() =>
            ZLinkSpotRetireTargetRuntime
                .TryCleanupExpiredStageAsync(
                    stage,
                    static _ => ValueTask.FromResult(false),
                    static _ => ValueTask.CompletedTask,
                    () => removed = true,
                    static () => ValueTask.FromException(new IOException("child cleanup failed")),
                    static () => CancellationToken.None
                )
                .AsTask()
        );

        Assert.False(removed);
        Assert.Equal(TargetStageAbortState.Staged, stage.AbortState);
    }

    [Fact]
    public async Task TargetAbortFailureKeepsAbortingStageForDuplicateResume()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            null!,
            new ZLinkFrameworkRegistration()
        );
        var stage = CreateTargetStageForHeldJournal();
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        Assert.True(target.TryTrackStage(fence, stage));
        var attempts = 0;

        await Assert.ThrowsAsync<IOException>(() =>
            stage
                .RunAbortCleanupAsync(() =>
                    Interlocked.Increment(ref attempts) == 1
                        ? ValueTask.FromException(new IOException("actor rollback failed"))
                        : ValueTask.CompletedTask
                )
                .AsTask()
        );

        Assert.Equal(TargetStageAbortState.Aborting, stage.AbortState);
        Assert.True(
            await stage.RunAbortCleanupAsync(() =>
            {
                Interlocked.Increment(ref attempts);
                return ValueTask.CompletedTask;
            })
        );
        Assert.Equal(2, attempts);
        Assert.Equal(TargetStageAbortState.Aborted, stage.AbortState);
        target.CompleteStage(stage, TargetStageTerminalOutcome.Aborted);
        target.CompleteStage(stage, TargetStageTerminalOutcome.Aborted);
        Assert.Equal(1, target.TerminalTombstoneCount);
        Assert.False(await stage.RunAbortCleanupAsync(static () => ValueTask.CompletedTask));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ParticipantErrorsLeaveOnlyFailedRowsForRetry(bool markersOnly)
    {
        var stage = CleanupStage(4);
        var keys = stage.Envelope.Participants.Select(item => item.AuthorityKey).ToArray();
        var calls = new List<ZLinkAuthorityKey>();
        var held = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var deadline = new CancellationTokenSource();
        using var observations = new CleanupObservations(stage);
        ValueTask<bool> NormalizeAsync(ZLinkAuthorityKey key)
        {
            calls.Add(key);
            if (key == keys[0])
                throw ZLinkLocationStoreFailure.IsolatedAuthority(key);
            if (key == keys[1])
                return new ValueTask<bool>(held.Task);
            return ValueTask.FromResult(true);
        }

        var pass = ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
            stage,
            static () => true,
            NormalizeAsync,
            deadline.Token,
            deadline: markersOnly ? deadline.Token : default
        );
        Assert.Equal(keys, calls);
        held.SetException(ZLinkLocationStoreFailure.IsolatedAuthority(keys[1]));
        await pass;
        await Task.WhenAll(stage.InFlight.Values);
        var retried = new List<ZLinkAuthorityKey>();
        await ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
            stage,
            () =>
                ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                    stage,
                    static () => true,
                    key =>
                    {
                        retried.Add(key);
                        return ValueTask.FromResult(true);
                    },
                    CancellationToken.None
                )
        );
        Assert.Equal(markersOnly ? keys.Length : 2, retried.Count);
        Assert.Contains(keys[0], retried);
        Assert.Contains(keys[1], retried);
        Assert.True(stage.Terminal.Task.IsCompletedSuccessfully);
        observations.AssertCount(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CleanupFailureAfterLeaseLossIsSilent(bool markersOnly)
    {
        var stage = CleanupStage(2);
        using var observations = new CleanupObservations(stage);
        using var deadline = new CancellationTokenSource();
        var active = true;
        await ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
            stage,
            () => active,
            key =>
            {
                active = false;
                throw ZLinkLocationStoreFailure.IsolatedAuthority(key);
            },
            deadline.Token,
            deadline: markersOnly ? deadline.Token : default
        );
        Assert.True(stage.Terminal.Task.IsCanceled);
        observations.AssertCount(0);
    }

    [Fact]
    public async Task StoreCancellationWithLiveLeaseWarnsOnceAndKeepsParticipantPending()
    {
        var stage = CleanupStage(1);
        using var observations = new CleanupObservations(stage);
        await ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
            stage,
            static () => true,
            _ => throw new OperationCanceledException(),
            CancellationToken.None
        );
        observations.AssertCount(1);
        Assert.Equal(
            stage.Envelope.Participants[0].AuthorityKey,
            Assert.Single(stage.PendingNormalization!)
        );
    }

    [Theory]
    [InlineData(true, false, 1)]
    [InlineData(false, false, 0)]
    [InlineData(true, true, 0)]
    public async Task MarkerDeadlineRequiresLiveOwner(bool leased, bool stopping, int expected)
    {
        var stage = CleanupStage(80);
        var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var clock = new ControllableTimeProvider();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(1), clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(
            stage.NormalizationStop.Token,
            deadline.Token
        );
        using var observations = new CleanupObservations(stage);
        var active = true;
        var blocked = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var calls = 0;
        var pass = ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
            stage,
            () => active && !stage.NormalizationStop.IsCancellationRequested,
            _ =>
            {
                calls++;
                return new ValueTask<bool>(calls == 1 ? first.Task : blocked.Task);
            },
            attempt.Token,
            () => wake.TrySetResult(),
            deadline: deadline.Token
        );
        Assert.Equal(64, calls);
        active = leased;
        if (stopping)
            stage.NormalizationStop.Cancel();
        else
            clock.Advance(TimeSpan.FromSeconds(1));
        await pass.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(64, calls);
        Assert.False(wake.Task.IsCompleted);
        first.SetResult(true);
        if (leased && !stopping)
        {
            await wake.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var completed = new List<ZLinkAuthorityKey>();
            await ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                stage,
                () => active && !stage.NormalizationStop.IsCancellationRequested,
                key =>
                {
                    completed.Add(key);
                    return ValueTask.FromResult(true);
                },
                stage.NormalizationStop.Token
            );
            var waiting = stage.Envelope.Participants.Skip(64);
            Assert.Equal(waiting.Select(item => item.AuthorityKey), completed);
            Assert.Equal(63, stage.InFlight.Count);
            Assert.Single(stage.PendingNormalization!);
        }
        blocked.SetResult(false);
        await Task.WhenAll(stage.InFlight.Values);
        observations.AssertCount(expected);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CleanupRefillsBoundedSlotsAfterFailure(bool markersOnly)
    {
        var stage = CleanupStage(96);
        using var deadline = new CancellationTokenSource();
        var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writes = new ConcurrentDictionary<ZLinkAuthorityKey, int>();
        var held = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var failed = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var first = stage.Envelope.Participants[0].AuthorityKey;
        ValueTask<bool> WriteAsync(ZLinkAuthorityKey key)
        {
            var count = writes.AddOrUpdate(key, 1, static (_, previous) => previous + 1);
            if (count > 1)
                return ValueTask.FromResult(true);
            return new ValueTask<bool>(key == first ? failed.Task : held.Task);
        }

        ValueTask PassAsync() =>
            ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                stage,
                static () => true,
                WriteAsync,
                deadline.Token,
                () => wake.TrySetResult(),
                markersOnly ? deadline.Token : default
            );

        var pass = PassAsync().AsTask();
        Assert.Equal(64, writes.Count);
        Assert.Equal(64, stage.InFlight.Count);
        if (!markersOnly)
        {
            await pass;
            await PassAsync();
        }
        failed.SetException(ZLinkLocationStoreFailure.IsolatedAuthority(first));
        if (!markersOnly)
        {
            await wake.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await PassAsync();
            Assert.Equal(65, writes.Count);
            Assert.Equal(64, stage.InFlight.Count);
        }
        held.SetResult(true);
        if (!markersOnly)
        {
            await Task.WhenAll(stage.InFlight.Values);
            await PassAsync();
        }
        else
            await pass;
        Assert.Equal(96, writes.Count);
        Assert.All(writes.Values, count => Assert.Equal(1, count));
    }

    private static TargetStage CleanupStage(int count)
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var root = stage.Envelope.Participants[0];
        var participants = Enumerable
            .Range(1, count - 1)
            .Select(index =>
                root with
                {
                    ObjectKind = ZLinkPlacementObjectKind.Actor,
                    AuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey($"actor-{index}"),
                }
            )
            .Prepend(root)
            .ToArray();
        return stage with { Envelope = stage.Envelope with { Participants = participants } };
    }

    private sealed class CleanupObservations : TraceListener
    {
        private readonly MeterListener _listener = new();
        private readonly string _aggregate;
        private long _failures;
        private int _warnings;

        internal CleanupObservations(TargetStage stage)
        {
            _aggregate = stage.Envelope.AggregateId.ToString("N");
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "zlink.relocation.publication_clear_failed")
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>(
                (_, value, _, _) => Interlocked.Add(ref _failures, value)
            );
            _listener.Start();
            Trace.Listeners.Add(this);
        }

        public override void Write(string? message) { }

        public override void WriteLine(string? message)
        {
            if (message?.Contains(_aggregate, StringComparison.Ordinal) == true)
                Interlocked.Increment(ref _warnings);
        }

        internal void AssertCount(int expected)
        {
            Assert.Equal(expected, _warnings);
            Assert.Equal((long)expected, _failures);
        }

        protected override void Dispose(bool disposing)
        {
            Trace.Listeners.Remove(this);
            _listener.Dispose();
            base.Dispose(disposing);
        }
    }

    [Fact]
    public async Task JoinWaitsForPendingParticipantsAcrossConflictsAndLostResponses()
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var first = stage.Envelope.Participants[0];
        var second = first with
        {
            ObjectKind = ZLinkPlacementObjectKind.Actor,
            AuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("a"),
        };
        stage = stage with { Envelope = stage.Envelope with { Participants = [first, second] } };
        var writes = 0;
        var completedWrites = 0;
        var join = ZLinkActorRemoteJoiner
            .WaitForTargetCleanupAsync(
                stage.Terminal.Task,
                static () => false,
                CancellationToken.None
            )
            .AsTask();

        ValueTask PollAsync() =>
            ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
                stage,
                () =>
                    ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                        stage,
                        static () => true,
                        key =>
                        {
                            if (key == first.AuthorityKey)
                            {
                                completedWrites++;
                                return ValueTask.FromResult(true);
                            }
                            writes++;
                            if (writes == 1)
                                throw new IOException("Store write response lost.");
                            return ValueTask.FromResult(writes > 11);
                        },
                        CancellationToken.None
                    )
            );

        for (var attempt = 0; attempt < 11; attempt++)
        {
            await PollAsync();
            Assert.False(join.IsCompleted);
        }
        Assert.Equal(1, completedWrites);
        await PollAsync();
        await join.WaitAsync(TimeSpan.FromSeconds(5));
        await PollAsync();
        Assert.Equal(12, writes);
        Assert.Equal(1, completedWrites);
    }

    [Fact]
    public async Task PendingWriteDoesNotBlockAnotherParticipantOrStartTwice()
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var root = stage.Envelope.Participants[0];
        var member = root with
        {
            ObjectKind = ZLinkPlacementObjectKind.Actor,
            AuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("held"),
        };
        stage = stage with { Envelope = stage.Envelope with { Participants = [root, member] } };
        var held = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var wake = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var memberWrites = 0;
        var rootWrites = 0;
        ValueTask<bool> NormalizeAsync(ZLinkAuthorityKey key)
        {
            if (key == root.AuthorityKey)
                return ValueTask.FromResult(++rootWrites == 2);
            memberWrites++;
            return new ValueTask<bool>(held.Task);
        }

        ValueTask PollAsync() =>
            ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
                stage,
                () =>
                    ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                        stage,
                        static () => true,
                        NormalizeAsync,
                        CancellationToken.None,
                        () => wake.TrySetResult()
                    )
            );

        await PollAsync();
        await PollAsync();
        Assert.Equal(2, rootWrites);
        Assert.Equal(1, memberWrites);
        Assert.False(stage.Terminal.Task.IsCompleted);
        held.SetResult(true);
        await wake.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await PollAsync();
        Assert.True(stage.Terminal.Task.IsCompletedSuccessfully);
        Assert.Equal(1, memberWrites);
    }

    [Theory]
    [InlineData(false, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(true, ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task PendingJoinEndsWhenTargetCleanupStops(
        bool draining,
        ZLinkFrameworkErrorKind expected
    )
    {
        var (stage, _) = CreateCanonicalPublishedReconciliationFixture();
        var active = true;
        var attempts = 0;
        ValueTask PollAsync() =>
            ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
                stage,
                () =>
                    ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                        stage,
                        () => active,
                        _ =>
                        {
                            attempts++;
                            return ValueTask.FromResult(false);
                        },
                        CancellationToken.None
                    )
            );

        await PollAsync();
        var join = ZLinkActorRemoteJoiner
            .WaitForTargetCleanupAsync(stage.Terminal.Task, () => draining, CancellationToken.None)
            .AsTask();
        Assert.False(join.IsCompleted);
        active = false;
        await PollAsync();
        Assert.True(stage.Terminal.Task.IsCompleted);
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            join.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(expected, error.Kind);
        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task LostProgressRemovalResponseIsConfirmedWithoutASecondWrite()
    {
        var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
        var entry = candidate.Authorities[0];
        var store = new RecordingAuthorityStore { ThrowAfterCommit = true };
        store.Seed(entry.Key, entry.Snapshot);
        var writes = 0;

        async ValueTask<bool> ClearAsync(ZLinkAuthorityKey key)
        {
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            if (
                !ZLinkSpotRetireTargetRuntime.OwnsProgress(
                    entry.Snapshot,
                    current,
                    stage.Envelope.AggregateId
                )
            )
                return true;
            writes++;
            var result = await store.CompareExchangeAuthorityAsync(
                key,
                current.StoreVersion,
                ZLinkSpotRetireTargetRuntime.ProgressRemoval(entry.Snapshot, current)
            );
            return result is ZLinkAuthorityCompareExchangeResult.Stored;
        }

        ValueTask PollAsync() =>
            ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
                stage,
                () =>
                    ZLinkSpotRetireTargetRuntime.RetryPendingAsync(
                        stage,
                        static () => true,
                        ClearAsync,
                        CancellationToken.None
                    )
            );

        await PollAsync();
        Assert.False(stage.Terminal.Task.IsCompleted);
        await PollAsync();
        Assert.True(stage.Terminal.Task.IsCompletedSuccessfully);
        Assert.Equal(1, writes);
        var stored = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(entry.Key)
        );
        Assert.Null(stored.Snapshot.Relocation);
        Assert.Equal(entry.Snapshot.Payload, stored.Snapshot.Payload);
    }

    [Fact]
    public void ProgressRemovalUsesCurrentPayloadAndRejectsSuccessorAuthorities()
    {
        var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
        var published = candidate.Authorities[0].Snapshot;
        var id = stage.Envelope.AggregateId;
        var current = published with { StoreVersion = "updated", Payload = new byte[] { 7, 9 } };
        Assert.True(ZLinkSpotRetireTargetRuntime.OwnsProgress(published, current, id));
        var removal = ZLinkSpotRetireTargetRuntime.ProgressRemoval(published, current);
        Assert.True(removal.ClearRelocation);
        Assert.Equal(current.Payload, removal.Payload);
        Assert.Equal(ZLinkAuthorityGenerationTransition.Preserve, removal.GenerationTransition);
        Assert.Same(current.Relocation, removal.Relocation);

        var otherRelocation = current.Relocation! with { RelocationId = Guid.NewGuid() };
        foreach (
            var successor in new[]
            {
                current with
                {
                    OwnerId = "next-owner",
                },
                current with
                {
                    OwnerLeaseGeneration = current.OwnerLeaseGeneration + 1,
                },
                current with
                {
                    ObjectGeneration = current.ObjectGeneration + 1,
                },
                current with
                {
                    AuthorityOwnerGeneration = current.AuthorityOwnerGeneration + 1,
                },
                current with
                {
                    Relocation = otherRelocation,
                },
                current with
                {
                    Relocation = null,
                },
            }
        )
            Assert.False(ZLinkSpotRetireTargetRuntime.OwnsProgress(published, successor, id));
    }

    [Fact]
    public async Task NormalizationFailureDoesNotSignalTerminalUntilConfirmed()
    {
        var stage = CreateTargetStageForHeldJournal();
        var authorityNormalized = false;

        await Assert.ThrowsAsync<IOException>(() =>
            ZLinkSpotRetireTargetRuntime
                .NormalizeAndSignalTerminalAsync(
                    stage,
                    () =>
                    {
                        authorityNormalized = true;
                        return ValueTask.FromException(
                            new IOException("normalization response lost")
                        );
                    }
                )
                .AsTask()
        );

        Assert.True(authorityNormalized);
        Assert.False(stage.Terminal.Task.IsCompleted);

        await ZLinkSpotRetireTargetRuntime.NormalizeAndSignalTerminalAsync(
            stage,
            static () => ValueTask.CompletedTask
        );

        Assert.True(stage.Terminal.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task NormalizationGenerationExhaustionDoesNotSignalTerminal()
    {
        var stage = CreateTargetStageForHeldJournal();

        await Assert.ThrowsAsync<ZLinkAuthorityGenerationExhaustedException>(() =>
            ZLinkSpotRetireTargetRuntime
                .NormalizeAndSignalTerminalAsync(
                    stage,
                    static () =>
                        ValueTask.FromException(
                            new ZLinkAuthorityGenerationExhaustedException("normalizing authority")
                        )
                )
                .AsTask()
        );

        Assert.False(stage.Terminal.Task.IsCompleted);
    }

    [Fact]
    public async Task TargetCatalogPublishesBeforeAuthorityNormalization()
    {
        var stage = CreateTargetStageForHeldJournal();
        var events = new List<string>();

        await ZLinkFrameworkRuntime.PublishCatalogBeforeNormalizationAsync(
            stage,
            () => events.Add("catalog"),
            () =>
            {
                Assert.Equal(1, Volatile.Read(ref stage.LocalCatalogPublished));
                events.Add("normalize");
                return ValueTask.CompletedTask;
            }
        );
        await ZLinkFrameworkRuntime.PublishCatalogBeforeNormalizationAsync(
            stage,
            () => events.Add("duplicate-catalog"),
            () =>
            {
                events.Add("normalize-retry");
                return ValueTask.CompletedTask;
            }
        );

        Assert.Equal(["catalog", "normalize", "normalize-retry"], events);
    }

    [Fact]
    public async Task CanonicalTargetCanPublishBeforeSourceCleanupNormalization()
    {
        var stage = CreateTargetStageForHeldJournal();
        var publications = 0;

        await ZLinkFrameworkRuntime.PublishCatalogBeforeNormalizationAsync(
            stage,
            () => publications++,
            normalizeAuthority: null
        );
        await ZLinkFrameworkRuntime.PublishCatalogBeforeNormalizationAsync(
            stage,
            () => publications++,
            normalizeAuthority: null
        );

        Assert.Equal(1, publications);
        Assert.Equal(1, Volatile.Read(ref stage.LocalCatalogPublished));
    }

    [Fact]
    public async Task TargetAdmissionOpensOnlyAfterPublicationAndOnlyOnce()
    {
        var stage = CreateTargetStageForHeldJournal();
        var opens = 0;

        // Published means "queue publication complete": restore, replay,
        // catalog, and the ready callback. Admission cannot open before it.
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(
                stage,
                () =>
                {
                    opens++;
                    return ValueTask.FromResult(true);
                }
            )
        );
        Volatile.Write(ref stage.Published, 1);

        // Queue publication alone is insufficient. Command 44 and application
        // admission both require the exact target authority publication.
        Assert.Equal(0, Volatile.Read(ref stage.AuthorityPublished));
        Assert.Equal(0, Volatile.Read(ref stage.SessionRoutesConverged));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(
                stage,
                () => ValueTask.FromResult(++opens > 0)
            )
        );
        Volatile.Write(ref stage.AuthorityPublished, 1);
        await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(
            stage,
            () =>
            {
                opens++;
                return ValueTask.FromResult(true);
            }
        );
        await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(
            stage,
            () =>
            {
                opens++;
                return ValueTask.FromResult(true);
            }
        );

        Assert.Equal(1, opens);
        Assert.Equal(1, Volatile.Read(ref stage.AdmissionOpened));
    }

    [Fact]
    public async Task PublishedStageSurvivesExpiryUntilSessionRoutesConverge()
    {
        using var services = CreateRuntimeServices();
        var registration = services.GetRequiredService<ZLinkFrameworkRegistration>();
        registration.Locations.UseInMemoryStores = true;
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            CreateBareRuntime(services),
            registration
        );
        var stage = CreateTargetStageForHeldJournal() with
        {
            ExpiresAt = System.Diagnostics.Stopwatch.GetElapsedTime(0) - TimeSpan.FromMinutes(1),
        };
        Volatile.Write(ref stage.Published, 1);
        Volatile.Write(ref stage.AuthorityPublished, 1);
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        Assert.True(target.TryTrackStage(fence, stage));
        var unknownFence = new ZLinkAggregateFence(Guid.NewGuid(), 1);

        // A published stage with route convergence pending must outlive its
        // expiry so the reconciliation poller can keep re-driving the route
        // commit.
        Assert.False(
            await target.PublishInboundAsync(
                unknownFence,
                stage.SourceNodeRid,
                CancellationToken.None
            )
        );
        Assert.Equal(1, target.ActiveStageCount);

        // Route convergence can finish while the stage still owns publication.
        Volatile.Write(ref stage.SessionRoutesConverged, 1);
        Assert.False(
            await target.PublishInboundAsync(
                unknownFence,
                stage.SourceNodeRid,
                CancellationToken.None
            )
        );
        Assert.Equal(1, target.ActiveStageCount);
        Assert.Equal(0, target.TerminalTombstoneCount);

        // Once publication and the session routes are complete, expiry removes the stage.
        stage.Terminal.SetResult();
        Assert.False(
            await target.PublishInboundAsync(
                unknownFence,
                stage.SourceNodeRid,
                CancellationToken.None
            )
        );
        Assert.Equal(0, target.ActiveStageCount);
        Assert.Equal(1, target.TerminalTombstoneCount);
    }

    [Fact]
    public void SessionRouteConvergenceIsSingleFlightAndDecoupledFromAdmission()
    {
        var stage = CreateTargetStageForHeldJournal();

        Assert.True(stage.TryBeginSessionRouteConvergence());
        Assert.False(stage.TryBeginSessionRouteConvergence());
        stage.EndSessionRouteConvergence();
        Assert.True(stage.TryBeginSessionRouteConvergence());
        stage.EndSessionRouteConvergence();

        using var services = CreateRuntimeServices();
        var runtime = CreateBareRuntime(services);
        // Route convergence only runs after queue publication.
        runtime.ScheduleRelocationSessionRouteConvergence(stage);
        Assert.Equal(0, Volatile.Read(ref stage.SessionRoutesConverged));

        // Queue publication alone cannot start command 44 before the exact
        // target authority is published.
        Volatile.Write(ref stage.Published, 1);
        runtime.ScheduleRelocationSessionRouteConvergence(stage);
        Assert.Equal(0, Volatile.Read(ref stage.SessionRoutesConverged));

        // A published target without bound-session actors has no route work.
        Volatile.Write(ref stage.AuthorityPublished, 1);
        runtime.ScheduleRelocationSessionRouteConvergence(stage);
        Assert.Equal(1, Volatile.Read(ref stage.SessionRoutesConverged));
    }

    [Fact]
    public async Task FirstAdmissionOpeningCreatesStableDrain()
    {
        var stage = CreateTargetStageForHeldJournal();
        Volatile.Write(ref stage.AuthorityPublished, 1);
        Volatile.Write(ref stage.Published, 1);

        // The first opening installs the drain for admitted target work.
        await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(stage, OpenAdmission);
        var drain = Assert.IsAssignableFrom<Task>(stage.AdmissionDrainTask);
        await ZLinkFrameworkRuntime.OpenTargetAdmissionOnceAsync(stage, UnexpectedOpening);

        Assert.Same(drain, stage.AdmissionDrainTask);
        Assert.Equal(1, Volatile.Read(ref stage.AdmissionOpened));

        static ValueTask<bool> UnexpectedOpening() =>
            throw new InvalidOperationException(
                "Already-open admission cannot record another opening."
            );

        static ValueTask<bool> OpenAdmission() => ValueTask.FromResult(true);
    }

    private static ServiceProvider CreateRuntimeServices()
    {
        var services = new ServiceCollection();
        var registration = new ZLinkFrameworkRegistration();
        services.AddSingleton(registration);
        return services.BuildServiceProvider();
    }

    private static ZLinkFrameworkRuntime CreateBareRuntime(ServiceProvider services)
    {
        var registration = services.GetRequiredService<ZLinkFrameworkRegistration>();
        return new ZLinkFrameworkRuntime(
            services,
            new ZLinkDotNetBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
    }

    [Fact]
    public void TargetRuntimeBoundsAndExpiresCompletedStageTombstones()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var target = new ZLinkSpotRetireTargetRuntime(
            services,
            null!,
            new ZLinkFrameworkRegistration()
        );

        for (var index = 0; index < 2_048; index++)
        {
            var envelope = CreateEnvelope() with { AggregateId = Guid.NewGuid() };
            var stage = CreateTargetStageForHeldJournal() with { Envelope = envelope };
            var fence = new ZLinkAggregateFence(envelope.AggregateId, envelope.AggregateGeneration);
            Assert.True(target.TryTrackStage(fence, stage));
            target.CompleteStage(stage, TargetStageTerminalOutcome.Completed);
        }

        Assert.Equal(0, target.ActiveStageCount);
        // The spec bounds completed-stage retention by time (up to 5 minutes,
        // 21-location-runtime), not by a fixed tombstone count. With no time
        // elapsed every completed stage is still retained as a terminal
        // tombstone, so all 2048 are present until RemoveExpiredTombstones runs.
        Assert.Equal(2_048, target.TerminalTombstoneCount);

        target.RemoveExpiredTombstones(
            System.Diagnostics.Stopwatch.GetElapsedTime(0)
                + ZLinkSpotRetireTargetRuntime.TombstoneRetention
                + TimeSpan.FromSeconds(1)
        );

        Assert.Equal(0, target.TerminalTombstoneCount);
    }

    [Fact]
    public void HeldIngressRequiresStrictSequenceWithoutRelocationSpecificCapacity()
    {
        ZLinkSpotRetireTargetRuntime.ValidateHeldRecords([
            new ZLinkSpotRetireHeldRecord(3, new byte[] { 1 }),
            new ZLinkSpotRetireHeldRecord(4, new byte[] { 2 }),
        ]);

        Assert.Throws<InvalidDataException>(() =>
            ZLinkSpotRetireTargetRuntime.ValidateHeldRecords([
                new ZLinkSpotRetireHeldRecord(4, new byte[] { 1 }),
                new ZLinkSpotRetireHeldRecord(4, new byte[] { 2 }),
            ])
        );

        var moreThanFormerCountLimit = Enumerable
            .Range(1, 1_025)
            .Select(static index => new ZLinkSpotRetireHeldRecord(checked((ulong)index), []))
            .ToArray();
        ZLinkSpotRetireTargetRuntime.ValidateHeldRecords(moreThanFormerCountLimit);

        var sharedPayload = new byte[(1024 * 1024) + 1];
        var moreThanFormerByteLimit = Enumerable
            .Range(1, 17)
            .Select(index => new ZLinkSpotRetireHeldRecord(checked((ulong)index), sharedPayload))
            .ToArray();
        Assert.True(
            moreThanFormerByteLimit.Sum(static record => record.Payload.LongLength)
                > 16L * 1024 * 1024
        );
        ZLinkSpotRetireTargetRuntime.ValidateHeldRecords(moreThanFormerByteLimit);
    }

    [Fact]
    public void HeldIngressBeyondFormerCodecLimitRoundTripsAndRestores()
    {
        const int recordCount = 65_537;
        var frozenRecord = CreateMinimalCanonicalFrozenRecord();
        Assert.Null(ServiceWireValidator.Validate(frozenRecord.Head));
        var accepted = Enumerable
            .Range(1, recordCount)
            .Select(index => new ZLinkRelocationQueuedJob(checked((ulong)index), frozenRecord))
            .ToArray();
        var inventory = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    new ZLinkAuthorityKey("spot:room"),
                    ZLinkPlacementObjectKind.UserSpot,
                    1,
                    1,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    []
                ),
                new ZLinkRelocationParticipantEnvelope(
                    new ZLinkAuthorityKey("actor:room:held"),
                    ZLinkPlacementObjectKind.Actor,
                    1,
                    1,
                    ReadOnlyMemory<byte>.Empty,
                    accepted,
                    []
                ),
            ]
        );

        var legacyEncoded = ZLinkRelocationEnvelopeCodec.Encode(inventory);
        var legacyDecoded = ZLinkRelocationEnvelopeCodec.Decode(legacyEncoded);
        Assert.Equal(recordCount, legacyDecoded.Participants[1].AcceptedJobs.Count);

        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            inventory,
            "room",
            nameof(RelocationRuntimeTests),
            RoutingId.From("target"),
            1
        );
        var canonicalDecoded = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(
            canonical
        );
        var restoredAccepted = canonicalDecoded.Participants[0].AcceptedJobs;
        Assert.Equal(recordCount, restoredAccepted.Count);
        Assert.Equal<ulong>(1, restoredAccepted[0].AcceptedSequence);
        Assert.Equal<ulong>(recordCount, restoredAccepted[^1].AcceptedSequence);

        var held = restoredAccepted
            .Select(static job => new ZLinkSpotRetireHeldRecord(
                job.AcceptedSequence,
                job.Payload.ToArray()
            ))
            .ToArray();
        ZLinkSpotRetireTargetRuntime.ValidateHeldRecords(held);

        var impossibleLegacyCount = ZLinkRelocationEnvelopeCodec.Encode(
            inventory with
            {
                Participants = [inventory.Participants[0]],
            }
        );
        var acceptedCountOffset =
            sizeof(uint) + sizeof(ushort) + 16 + sizeof(ulong) + sizeof(int) + 32 + sizeof(int);
        var keyLength = BinaryPrimitives.ReadUInt16LittleEndian(
            impossibleLegacyCount.AsSpan(acceptedCountOffset)
        );
        acceptedCountOffset += sizeof(ushort) + keyLength + sizeof(byte) + 2 * sizeof(ulong);
        var stateLength = BinaryPrimitives.ReadInt32LittleEndian(
            impossibleLegacyCount.AsSpan(acceptedCountOffset)
        );
        acceptedCountOffset += sizeof(int) + stateLength;
        BinaryPrimitives.WriteInt32LittleEndian(
            impossibleLegacyCount.AsSpan(acceptedCountOffset),
            int.MaxValue
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.Decode(impossibleLegacyCount)
        );
        using var impossibleLegacyStream = new MemoryStream(impossibleLegacyCount, writable: false);
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.Decode(impossibleLegacyStream)
        );
    }

    [Fact]
    public async Task PrecommitAbortRestoresSourceBeforeRouteUnseal()
    {
        var events = new List<string>();
        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            () =>
            {
                events.Add("durable-aborted");
                return ValueTask.CompletedTask;
            },
            () =>
            {
                events.Add("target-cleaned");
                return ValueTask.CompletedTask;
            },
            () =>
            {
                events.Add("staging-discarded");
                return ValueTask.CompletedTask;
            },
            () =>
            {
                events.Add("source-resumed");
                return ValueTask.CompletedTask;
            },
            () =>
            {
                events.Add("routes-unsealed");
                return ValueTask.CompletedTask;
            }
        );

        Assert.Equal(
            [
                "durable-aborted",
                "target-cleaned",
                "staging-discarded",
                "source-resumed",
                "routes-unsealed",
            ],
            events
        );
    }

    [Fact]
    public async Task PrecommitAbortCleansInventoryWhenSourceProgressIsAlreadyAbsent()
    {
        var inventoryCleanupRan = false;
        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            () =>
            {
                inventoryCleanupRan = true;
                return ValueTask.CompletedTask;
            }
        );

        Assert.True(inventoryCleanupRan);
    }

    [Fact]
    public async Task PrecommitAbortPropagatesProgressRemovalFailureAfterSourceAndRouteRecovery()
    {
        var events = new List<string>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
                () =>
                {
                    events.Add("abort-fence");
                    return ValueTask.CompletedTask;
                },
                () =>
                {
                    events.Add("target-cleanup");
                    return ValueTask.CompletedTask;
                },
                () =>
                {
                    events.Add("staging-cleanup");
                    return ValueTask.CompletedTask;
                },
                () =>
                {
                    events.Add("source-resume");
                    return ValueTask.CompletedTask;
                },
                () =>
                {
                    events.Add("route-unseal");
                    return ValueTask.CompletedTask;
                },
                () =>
                {
                    events.Add("progress-remove");
                    throw new InvalidOperationException("progress CAS failed");
                }
            )
        );

        Assert.Equal("progress CAS failed", exception.Message);
        Assert.Equal(
            [
                "abort-fence",
                "target-cleanup",
                "staging-cleanup",
                "source-resume",
                "route-unseal",
                "progress-remove",
            ],
            events
        );
    }

    [Fact]
    public async Task PrecommitAbortCrashBeforeDurableAckKeepsSourceSealed()
    {
        var targetCleaned = false;
        var sourceResumed = false;

        await Assert.ThrowsAsync<IOException>(() =>
            ZLinkSpotRetireScheduler
                .ExecutePrecommitAbortAsync(
                    () =>
                        new ValueTask(
                            Task.FromException(new IOException("durable abort outcome unknown"))
                        ),
                    () =>
                    {
                        targetCleaned = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => ValueTask.CompletedTask,
                    () =>
                    {
                        sourceResumed = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => ValueTask.CompletedTask
                )
                .AsTask()
        );

        Assert.False(targetCleaned);
        Assert.False(sourceResumed);
    }

    [Fact]
    public async Task PrecommitAbortTargetCleanupNackKeepsSourceSealed()
    {
        var stagingDiscarded = false;
        var sourceResumed = false;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkSpotRetireScheduler
                .ExecutePrecommitAbortAsync(
                    static () => ValueTask.CompletedTask,
                    () =>
                        new ValueTask(
                            Task.FromException(
                                new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "target cleanup NACK",
                                    ZLinkRetryAdvice.RetryAfterBackoff
                                )
                            )
                        ),
                    () =>
                    {
                        stagingDiscarded = true;
                        return ValueTask.CompletedTask;
                    },
                    () =>
                    {
                        sourceResumed = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => ValueTask.CompletedTask
                )
                .AsTask()
        );
        Assert.False(stagingDiscarded);
        Assert.False(sourceResumed);
    }

    [Fact]
    public async Task PrecommitAbortTargetCleanupTimeoutKeepsSourceSealed()
    {
        var sourceResumed = false;
        await Assert.ThrowsAsync<TimeoutException>(() =>
            ZLinkSpotRetireScheduler
                .ExecutePrecommitAbortAsync(
                    static () => ValueTask.CompletedTask,
                    () =>
                        new ValueTask(
                            Task.FromException(new TimeoutException("target cleanup timeout"))
                        ),
                    static () => ValueTask.CompletedTask,
                    () =>
                    {
                        sourceResumed = true;
                        return ValueTask.CompletedTask;
                    },
                    static () => ValueTask.CompletedTask
                )
                .AsTask()
        );
        Assert.False(sourceResumed);
    }

    [Fact]
    public async Task PrecommitAbortRouteUnsealFailureDoesNotGateSourceRestore()
    {
        var targetCleaned = false;
        var sourceResumed = false;
        var unsealAttempts = 0;

        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            static () => ValueTask.CompletedTask,
            () =>
            {
                targetCleaned = true;
                return ValueTask.CompletedTask;
            },
            static () => ValueTask.CompletedTask,
            () =>
            {
                sourceResumed = true;
                return ValueTask.CompletedTask;
            },
            () =>
            {
                unsealAttempts++;
                return ValueTask.FromException(
                    new ZLinkRelocationDataLostException("session route seal was not restored")
                );
            }
        );

        Assert.True(targetCleaned);
        Assert.True(sourceResumed);
        Assert.Equal(3, unsealAttempts);
    }

    [Fact]
    public async Task PrecommitAbortWithUnresponsiveSessionOwnerStillRestoresSource()
    {
        // The session owner never acknowledges: every re-send times out. The
        // abort must complete with source admission already restored and a
        // bounded number of unseal attempts.
        var order = new List<string>();

        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            null,
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            () =>
            {
                order.Add("source-resumed");
                return ValueTask.CompletedTask;
            },
            () =>
            {
                order.Add("unseal-attempt");
                return ValueTask.FromException(new TimeoutException("session owner never replied"));
            }
        );

        Assert.Equal(
            ["source-resumed", "unseal-attempt", "unseal-attempt", "unseal-attempt"],
            order
        );
    }

    [Fact]
    public async Task PrecommitAbortSourceSealRestoreFailureIsNotSuccess()
    {
        var routesUnsealed = false;
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            ZLinkSpotRetireScheduler
                .ExecutePrecommitAbortAsync(
                    static () => ValueTask.CompletedTask,
                    static () => ValueTask.CompletedTask,
                    static () => ValueTask.CompletedTask,
                    () =>
                        new ValueTask(
                            Task.FromException(
                                new ZLinkRelocationDataLostException("source seal token mismatch")
                            )
                        ),
                    () =>
                    {
                        routesUnsealed = true;
                        return ValueTask.CompletedTask;
                    }
                )
                .AsTask()
        );
        Assert.False(routesUnsealed);
    }

    [Fact]
    public void SpotMessageFollowDoesNotApplyFormerMessageAndByteBounds()
    {
        var owner = new ZLinkLocationOwnerToken("owner", 3);
        var messages = new ZLinkSpotMessageFollow(
            RoutingId.From("target"),
            5,
            11,
            12,
            7,
            19,
            owner,
            owner,
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30)
        );
        var messageLeases = new List<ZLinkSpotMessageFollow.AdmissionLease>();
        for (var index = 0; index < 1_025; index++)
        {
            Assert.True(messages.TryAcquire(0, out var lease));
            messageLeases.Add(lease!);
        }
        foreach (var lease in messageLeases)
            lease.Dispose();

        var bytes = new ZLinkSpotMessageFollow(
            RoutingId.From("target"),
            5,
            11,
            12,
            7,
            8,
            owner,
            owner,
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30)
        );
        Assert.True(bytes.TryAcquire(16L * 1024 * 1024, out var byteLease));
        Assert.True(bytes.TryAcquire(1, out var nextByteLease));
        byteLease!.Dispose();
        nextByteLease!.Dispose();
    }

    [Fact]
    public async Task SpotMessageFollowExpiryClosesAdmissionAndWaitsForAcceptedRelay()
    {
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            new ZLinkLocationOwnerToken("target-owner", 4),
            System.Diagnostics.Stopwatch.GetElapsedTime(0) - TimeSpan.FromMilliseconds(1)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));

        var drained = messageFollow.WaitForExpiryAndDrainAsync(CancellationToken.None).AsTask();

        Assert.False(drained.IsCompleted);
        Assert.False(messageFollow.TryAcquire(1, out _));
        lease!.Dispose();
        await drained.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
    }

    [Fact]
    public async Task SpotMessageFollowExpiryBeyondTimerLimitWaitsUntilCancelled()
    {
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            new ZLinkLocationOwnerToken("target-owner", 4),
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromDays(60)
        );
        using var cancellation = new CancellationTokenSource();

        var drained = messageFollow.WaitForExpiryAndDrainAsync(cancellation.Token).AsTask();

        Assert.False(drained.IsCompleted);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => drained);
    }

    [Fact]
    public void SpotMessageFollowCountsWireBytesAtConfiguredAdmissionBoundary()
    {
        const long byteCapacity = 16L * 1024 * 1024;
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var targetOwner = new ZLinkLocationOwnerToken("target-owner", 4);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            targetOwner,
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(8, byteCapacity)
        );
        var metadata = ZLinkMeshMetadataCodec.CreateWireMetadata(
            new ZLinkMessageMetadata(
                new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["trace"] = new string('x', 900),
                }
            )
        );
        using var channelHeader = ZLinkEnvelopeCodec.EncodeHeader(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "Follow",
                "mesh",
                ZLinkEnvelopeCodec.DefaultContentType,
                "1",
                null,
                null,
                null,
                null
            )
        );
        // protoc 25.1 encodes this ServiceRecord in 143 bytes and the ChannelHeader
        // with its trace metadata in 950 bytes. The raw payload adds three uint32 fields.
        const long fixedBytes = 143 + 950 + 3 * sizeof(uint);
        using var payload = new Message(checked((int)(byteCapacity - fixedBytes)));
        var encodedBytes = ZLinkServiceWireCodec.MeasureSpotMessageFollowEncodedBytes(
            request: true,
            new MeshOperationId(1, 2),
            "source-spot",
            "target-spot",
            5,
            RoutingId.From("target-node"),
            12,
            8,
            4,
            1,
            [channelHeader, payload],
            metadata
        );

        IReadOnlyList<Message> encodedParts = [channelHeader, payload];
        using var attached = ZLinkEnvelopeCodec.AttachRouteMetadata(ref encodedParts, metadata);
        Assert.NotNull(attached);
        var multipartBytes = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(
            encodedParts
        );
        var head = ZLinkServiceWireCodec.EncodeSpotRecord(
            true,
            (ulong)ServiceWireValidator.BOUNDS.signed64Max,
            new(1, 2),
            "source-spot",
            "target-spot",
            5,
            RoutingId.From("target-node"),
            12,
            8,
            4,
            1,
            multipartBytes
        );
        Assert.Equal(head.LongLength + multipartBytes, encodedBytes);
        Assert.Equal(byteCapacity, encodedBytes);
        Assert.True(messageFollow.TryAcquire(encodedBytes, out var lease));
        Assert.Equal((1, encodedBytes), messageFollow.AdmissionSnapshot());
        lease!.Dispose();
        Assert.False(messageFollow.TryAcquire(encodedBytes + 1, out _));
    }

    [Fact]
    public void SpotMessageFollowRejectsExpiredAndLoopedSourceRoutesAndClosesFullAdmission()
    {
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var targetOwner = new ZLinkLocationOwnerToken("target-owner", 4);
        var now = System.Diagnostics.Stopwatch.GetElapsedTime(0);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            targetOwner,
            now + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        using var current = MessageFollowSpotReceived(messageFollowHopCount: 1);
        using var looped = MessageFollowSpotReceived(messageFollowHopCount: 8);

        Assert.True(Matches(current, now));
        Assert.False(Matches(current, now + TimeSpan.FromSeconds(31)));
        Assert.False(Matches(looped, now));
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        Assert.False(messageFollow.TryAcquire(0, out _));
        lease!.Dispose();

        bool Matches(ZLinkBackendRouteReceived received, TimeSpan timestamp) =>
            messageFollow.MatchesSourceRoute(
                5,
                received.TargetNodeGeneration,
                received.AuthorityOwnerGeneration,
                received.OwnerLeaseGeneration,
                received.MessageFollowHopCount,
                timestamp
            );
    }

    [Fact]
    public void SpotMessageFollowKeepsActiveRouteAfterRejectedFrame()
    {
        var now = System.Diagnostics.Stopwatch.GetElapsedTime(0);
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            new ZLinkLocationOwnerToken("target-owner", 4),
            now + TimeSpan.FromSeconds(30)
        );

        Assert.False(messageFollow.ShouldRemoveAfterRejectedFrame(now));
        Assert.True(messageFollow.ShouldRemoveAfterRejectedFrame(now + TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public void SpotMessageFollowRequestSubmitExceptionReleasesAdmissionAndDisposesIngress()
    {
        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            new ZLinkLocationOwnerToken("target-owner", 4),
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        var payload = new Message((ReadOnlySpan<byte>)new byte[] { 1, 2, 3 });
        var received = new ZLinkBackendRouteReceived(
            [payload],
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(1, 2)
        );
        var failure = new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);

        var thrown = Assert.Throws<ZlinkSubmitException>(() =>
            ZLinkSpotActivation.SubmitSpotMessageFollowRequest(received, lease!, _ => throw failure)
        );

        Assert.Same(failure, thrown);
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
        Assert.True(MessageTestAssertions.IsDisposed(payload));
    }

    [Fact]
    public void SpotMessageFollowPreservesRemainingDeadlineAndDropsLateReply()
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(4_102_444_800_000);
        var deadline = checked((ulong)now.AddMilliseconds(1_250).ToUnixTimeMilliseconds());
        using var timed = new ZLinkBackendRouteReceived(
            [new Message((ReadOnlySpan<byte>)new byte[] { 1 })],
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(1, 2),
            deadlineUnixMs: deadline
        );
        Assert.Equal(
            TimeSpan.FromMilliseconds(1_250),
            ZLinkSpotActivation.RemainingRequestTimeout(timed, now)
        );
        Assert.Equal(
            TimeSpan.Zero,
            ZLinkSpotActivation.RemainingRequestTimeout(timed, now.AddMilliseconds(1_250))
        );

        var owner = new ZLinkLocationOwnerToken("source-owner", 3);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            owner,
            new ZLinkLocationOwnerToken("target-owner", 4),
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        var replyCount = 0;
        var expired = new ZLinkBackendRouteReceived(
            [new Message((ReadOnlySpan<byte>)new byte[] { 2 })],
            RoutingId.From("caller-node"),
            "source-spot",
            8,
            _ =>
            {
                replyCount++;
                return SubmitResult.Ok;
            },
            operationId: new MeshOperationId(1, 3),
            deadlineUnixMs: checked(
                (ulong)DateTimeOffset.UtcNow.AddSeconds(-1).ToUnixTimeMilliseconds()
            )
        );
        ZLinkBackendTerminalRequestCallback? callback = null;
        Assert.True(
            ZLinkSpotActivation.SubmitSpotMessageFollowRequest(
                expired,
                lease!,
                candidate =>
                {
                    callback = candidate;
                    return true;
                }
            )
        );
        Assert.NotNull(callback);
        var latePart = new Message((ReadOnlySpan<byte>)new byte[] { 3 });
        callback!(RequestResult.Ok, 0, [latePart]);

        Assert.Equal(0, replyCount);
        Assert.True(MessageTestAssertions.IsDisposed(latePart));
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
    }

    [Fact]
    public void SpotMessageFollowRejectedSubmitRepliesUnavailableBeforeDisposingIngress()
    {
        using var services = CreateRuntimeServices();
        var runtime = CreateBareRuntime(services);
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            new ZLinkLocationOwnerToken("source-owner", 3),
            new ZLinkLocationOwnerToken("target-owner", 4),
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "mesh",
            "Ping"
        );
        var request = ZLinkEnvelopeCodec.EncodeParts(
            header,
            new { Value = 1 },
            typeof(object),
            null
        );
        var payload = request[0];
        ZLinkEnvelopeHeader? replyHeader = null;
        var replies = 0;
        var received = new ZLinkBackendRouteReceived(
            request,
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            parts =>
            {
                replies++;
                replyHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
                return SubmitResult.Ok;
            },
            operationId: new MeshOperationId(1, 5)
        );

        Assert.False(
            ZLinkSpotActivation.SubmitSpotMessageFollowRequest(received, lease!, static _ => false)
        );
        ZLinkSpotActivationDispatcher.RejectApplicationRouteForRelocation(
            received,
            "mesh",
            runtime
        );

        Assert.Equal(1, replies);
        Assert.Equal("unavailable", replyHeader?.ErrorCode);
        Assert.True(request.All(MessageTestAssertions.IsDisposed));
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
    }

    [Fact]
    public void SpotMessageFollowExpiredFailureDisposesPartsIngressAndAdmissionWithoutReply()
    {
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            new ZLinkLocationOwnerToken("source-owner", 3),
            new ZLinkLocationOwnerToken("target-owner", 4),
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        var payload = new Message((ReadOnlySpan<byte>)new byte[] { 1 });
        var replyCount = 0;
        var received = new ZLinkBackendRouteReceived(
            [payload],
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            _ =>
            {
                replyCount++;
                return SubmitResult.Ok;
            },
            operationId: new MeshOperationId(1, 6),
            deadlineUnixMs: checked(
                (ulong)DateTimeOffset.UtcNow.AddSeconds(-1).ToUnixTimeMilliseconds()
            ),
            terminalReply: (_, _) =>
            {
                replyCount++;
                return SubmitResult.Ok;
            }
        );
        ZLinkBackendTerminalRequestCallback? callback = null;

        Assert.True(
            ZLinkSpotActivation.SubmitSpotMessageFollowRequest(
                received,
                lease!,
                candidate =>
                {
                    callback = candidate;
                    return true;
                }
            )
        );
        var latePart = new Message((ReadOnlySpan<byte>)new byte[] { 2 });
        callback!(
            RequestResult.InternalError,
            (int)Pb.FrameworkErrorCode.RouteNotConnected,
            [latePart]
        );

        Assert.Equal(0, replyCount);
        Assert.True(MessageTestAssertions.IsDisposed(payload));
        Assert.True(MessageTestAssertions.IsDisposed(latePart));
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
    }

    [Theory]
    [InlineData(
        RequestResult.InternalError,
        (int)Pb.FrameworkErrorCode.RouteNotConnected,
        ZLinkFrameworkErrorKind.Unavailable
    )]
    [InlineData(RequestResult.TimedOut, 0, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(RequestResult.Conflict, -1, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(
        RequestResult.Conflict,
        (int)Pb.FrameworkErrorCode.SpotGenerationStale,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    public void SpotMessageFollowForwardsTerminalFailureAndFailureCode(
        RequestResult result,
        int failureErrno,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        var messageFollow = new ZLinkSpotMessageFollow(
            RoutingId.From("target-node"),
            5,
            11,
            12,
            7,
            8,
            new ZLinkLocationOwnerToken("source-owner", 3),
            new ZLinkLocationOwnerToken("target-owner", 4),
            Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(30),
            new ZLinkBoundedIngressAdmission(1, 64)
        );
        Assert.True(messageFollow.TryAcquire(64, out var lease));
        RequestResult? forwardedResult = null;
        uint? forwardedCode = null;
        ZLinkFrameworkErrorKind? publicKind = null;
        var started = Stopwatch.GetTimestamp();
        var received = new ZLinkBackendRouteReceived(
            [new Message((ReadOnlySpan<byte>)new byte[] { 1 })],
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(1, 4),
            deadlineUnixMs: checked(
                (ulong)DateTimeOffset.UtcNow.AddSeconds(30).ToUnixTimeMilliseconds()
            ),
            terminalReply: (terminal, code) =>
            {
                forwardedResult = terminal;
                forwardedCode = code;
                publicKind = Assert
                    .IsType<ZLinkFrameworkException>(
                        ZLinkRequestFailureMapper.CreateCompletionException(
                            terminal,
                            checked((int)code),
                            "Message Follow"
                        )
                    )
                    .Kind;
                return SubmitResult.Ok;
            }
        );
        ZLinkBackendTerminalRequestCallback? callback = null;

        Assert.True(
            ZLinkSpotActivation.SubmitSpotMessageFollowRequest(
                received,
                lease!,
                candidate =>
                {
                    callback = candidate;
                    return true;
                }
            )
        );

        callback!(result, failureErrno, []);

        Assert.Equal(result, forwardedResult);
        Assert.Equal((uint)Math.Max(failureErrno, 0), forwardedCode);
        Assert.Equal(expectedKind, publicKind);
        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(1));
        Assert.Equal((0, 0L), messageFollow.AdmissionSnapshot());
    }

    [Fact]
    public void StaleSpotMessageFollowReturnsTypedGenerationError()
    {
        using var services = CreateRuntimeServices();
        var runtime = CreateBareRuntime(services);
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "mesh",
            "Ping"
        );
        var request = ZLinkEnvelopeCodec.EncodeParts(
            header,
            new { Value = 1 },
            typeof(object),
            null
        );
        ZLinkEnvelopeHeader? replyHeader = null;
        var received = new ZLinkBackendRouteReceived(
            request,
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            parts =>
            {
                replyHeader = ZLinkEnvelopeCodec.DecodeHeader(parts);
                return SubmitResult.Ok;
            }
        );

        ZLinkSpotActivationDispatcher.RejectApplicationRouteForStaleMessageFollow(
            received,
            "mesh",
            runtime
        );

        Assert.NotNull(replyHeader);
        Assert.Equal("invalid_operation", replyHeader!.ErrorCode);
    }

    private static ZLinkBackendRouteReceived MessageFollowSpotReceived(
        byte messageFollowHopCount
    ) =>
        new(
            [new Message((ReadOnlySpan<byte>)new byte[] { 1 })],
            RoutingId.From("caller-node"),
            "source-spot",
            7,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(1, 2),
            targetNodeGeneration: 11,
            authorityOwnerGeneration: 7,
            ownerLeaseGeneration: 3,
            messageFollowHopCount: messageFollowHopCount
        );

    [Fact]
    public async Task ExactActorRelocationAdapterCapturesAndRestoresSameActorInstance()
    {
        var adapter = new RecordingActorRelocationAdapter();
        await using var services = new ServiceCollection()
            .AddSingleton(adapter)
            .BuildServiceProvider();
        var relocation = new ZLinkObjectRelocationRegistration(
            typeof(TestRelocatableActor),
            new ZLinkObjectPlacementOptions(),
            PolicyKind: 2,
            typeof(RecordingActorRelocationAdapter),
            new ZLinkActorRelocationAdapterInvoker<TestRelocatableActor>(
                typeof(RecordingActorRelocationAdapter)
            )
        );
        var actor = new TestRelocatableActor("actor-1", null!);

        var captured = await ZLinkActorRelocationRegistry.CaptureAsync(
            services,
            relocation,
            actor,
            CancellationToken.None
        );
        await using var restoreScope = services.CreateAsyncScope();
        await ZLinkActorRelocationRegistry.RestoreAsync(
            restoreScope.ServiceProvider,
            relocation,
            actor,
            captured,
            CancellationToken.None
        );

        Assert.Equal(new byte[] { 1, 2, 3 }, captured);
        Assert.Equal(new byte[] { 1, 2, 3 }, adapter.RestoredPayload);
    }

    [Fact]
    public void ActorRelocationEnvelopeUsesExactPolicyMarkerAndMeasuredBytes()
    {
        var relocation = new ZLinkObjectRelocationRegistration(
            typeof(TestRelocatableActor),
            new ZLinkObjectPlacementOptions(),
            PolicyKind: 2,
            typeof(TestActorRelocationAdapter),
            new ZLinkActorRelocationAdapterInvoker<TestRelocatableActor>(
                typeof(TestActorRelocationAdapter)
            )
        );
        var request = new ZLinkRemoteActorJoinRequest(
            "actor-1",
            "Game.Actor",
            "handoff-1",
            null,
            null,
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            "root-1",
            17,
            Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            8,
            new byte[32],
            "application/json",
            new byte[] { 4, 5 },
            [],
            "source-entry",
            new byte[] { 6 },
            7,
            8
        );

        Assert.Equal(
            new byte[] { 1, 2, 3 },
            ZLinkActorRelocationRegistry
                .ValidateIncomingPayload(
                    relocation,
                    request.ActorType,
                    request.RelocationContentType,
                    new byte[] { 1, 2, 3 }
                )
                .ToArray()
        );
        Assert.Equal(
            64 * 1024 + 2 + 1 + "root-1".Length * 3 + 32,
            ZLinkRemoteActorJoinPackets.MeasureRelocationPayloadBytes(request)
        );
        Assert.False(
            ZLinkActorHandoffRequestIdentity.Matches(
                request,
                request with
                {
                    ActorGeneration = request.ActorGeneration + 1,
                }
            )
        );

        var recreate = relocation with
        {
            PolicyKind = 1,
            AdapterType = null,
            AdapterInvoker = null,
        };
        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRelocationRegistry.ValidateIncomingPayload(
                recreate,
                request.ActorType,
                request.RelocationContentType,
                new byte[] { 1, 2, 3 }
            )
        );
    }

    [Fact]
    public async Task Authority_relocation_moves_owner_and_active_allocation_in_one_cas()
    {
        var store = new ZLinkInMemoryLocationStore();
        var source = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("source-owner", TimeSpan.FromMinutes(1))
        );
        var target = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("target-owner", TimeSpan.FromMinutes(1))
        );
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("source", source.Token),
            ZLinkLocationWriteIntent.NewClaim
        );
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("target", target.Token, placementWeight: 0),
            ZLinkLocationWriteIntent.NewClaim
        );
        var key = new ZLinkAuthorityKey("actor:mesh:actor-1");
        var creating = new byte[] { 0x11, 0x00, 0xff };
        var ready = new byte[] { 0x22, 0x00, 0xfe };
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.Actor,
                    key,
                    "Game.Actor",
                    "intent-1"u8.ToArray(),
                    new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("source")),
                    1,
                    source.Token,
                    creating,
                    ActorCapacity()
                )
            )
        );
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reservation.Reservation, ready)
        );
        Assert.Equal(ready, committed.Snapshot.Payload.ToArray());
        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("source")),
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );

        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target")),
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        var preparedPayload = new byte[] { 0x33, 0x00, 0xfd };
        var prepared = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    preparedPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal(source.Token.OwnerId, prepared.Snapshot.OwnerId);
        Assert.Equal(preparedPayload, prepared.Snapshot.Payload.ToArray());
        var opaque = new byte[] { 0xde, 0xad, 0x00, 0xbe, 0xef };
        var moved = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                key,
                prepared.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    opaque,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    target.Token,
                    committed.Snapshot.Allocation with
                    {
                        Descriptor = new ZLinkMeshNodeDescriptorKey(
                            "mesh",
                            RoutingId.From("target")
                        ),
                        DescriptorLifecycleGeneration = 1,
                    },
                    prepared.Snapshot.AuthorityOwnerGeneration + 1
                )
            )
        );

        Assert.Equal(opaque, moved.Snapshot.Payload.ToArray());
        Assert.Equal(target.Token.OwnerId, moved.Snapshot.OwnerId);
        Assert.Equal(target.Token.LeaseGeneration, moved.Snapshot.OwnerLeaseGeneration);
        Assert.Equal(
            prepared.Snapshot.AuthorityOwnerGeneration + 1,
            moved.Snapshot.AuthorityOwnerGeneration
        );
        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("source")),
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target")),
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
    }

    [Fact]
    public async Task Creation_abort_and_delete_release_exact_capacity_bucket()
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("capacity-owner", TimeSpan.FromMinutes(1))
        );
        var descriptor = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("capacity-node"));
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("capacity-node", owner.Token),
            ZLinkLocationWriteIntent.NewClaim
        );

        var abortedReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:aborted", descriptor, owner.Token, capacityDelta: 1)
            )
        );
        Assert.Equal(
            (1L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(
            await store.AbortAsync(abortedReservation.Reservation)
        );
        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );

        var committedReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:deleted", descriptor, owner.Token, capacityDelta: 1)
            )
        );
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(committedReservation.Reservation, new byte[] { 0x44 })
        );
        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                new ZLinkAuthorityKey("actor:mesh:deleted"),
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
    }

    [Fact]
    public async Task Placement_capacity_usage_continues_across_descriptor_lifecycle()
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("lifecycle-capacity-owner", TimeSpan.FromMinutes(1))
        );
        var descriptor = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("lifecycle-node"));
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("lifecycle-node", owner.Token, activeLimit: 1),
            ZLinkLocationWriteIntent.NewClaim
        );

        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:lifecycle-capacity", descriptor, owner.Token)
            )
        );
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reservation.Reservation, new byte[] { 0x55 })
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await store.RemoveMeshNodeAsync(descriptor, owner.Token)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await store.UpdateMeshNodeAsync(
                    AuthorityDescriptor("lifecycle-node", owner.Token, activeLimit: 1) with
                    {
                        LifecycleGeneration = 2,
                        DescriptorRevision = 2,
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await store.ReserveAsync(
                ObjectReservation(
                    "actor:mesh:lifecycle-capacity-next",
                    descriptor,
                    owner.Token,
                    lifecycleGeneration: 2
                )
            )
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await store.CompareExchangeAuthorityAsync(
                reservation.Reservation.Key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation(
                    "actor:mesh:lifecycle-capacity-next",
                    descriptor,
                    owner.Token,
                    lifecycleGeneration: 2
                )
            )
        );
    }

    [Fact]
    public async Task Creation_admission_checks_stable_type_and_capacity_limits()
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("bounded-owner", TimeSpan.FromMinutes(1))
        );
        var descriptorKey = new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("bounded-node"));
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("bounded-node", owner.Token, activeLimit: 1, pendingLimit: 1),
            ZLinkLocationWriteIntent.NewClaim
        );

        Assert.IsType<ZLinkObjectReserveResult.Conflict>(
            await store.ReserveAsync(
                ObjectReservation(
                    "actor:mesh:wrong-profile",
                    descriptorKey,
                    owner.Token,
                    stableType: "Other.Actor"
                )
            )
        );

        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:first", descriptorKey, owner.Token)
            )
        );
        var pendingDescriptor = Assert.Single(
            (await store.ListMeshNodesAsync("mesh", default)).Items,
            value => value.Rid == RoutingId.From("bounded-node")
        );
        Assert.Equal(0, pendingDescriptor.Capacity.Actors.Active);
        Assert.Equal(1, pendingDescriptor.Capacity.Actors.Reserved);
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:pending-overflow", descriptorKey, owner.Token)
            )
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(first.Reservation, new byte[] { 0x01 })
        );
        var activeDescriptor = Assert.Single(
            (await store.ListMeshNodesAsync("mesh", default)).Items,
            value => value.Rid == RoutingId.From("bounded-node")
        );
        Assert.Equal(1, activeDescriptor.Capacity.Actors.Active);
        Assert.Equal(0, activeDescriptor.Capacity.Actors.Reserved);
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await store.ReserveAsync(
                ObjectReservation("actor:mesh:active-overflow", descriptorKey, owner.Token)
            )
        );
    }

    [Fact]
    public async Task Descriptor_renew_requires_exact_fence_revision_and_immutable_fields()
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("descriptor-owner", TimeSpan.FromMinutes(1))
        );
        var descriptor = AuthorityDescriptor("descriptor-node", owner.Token);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.IgnoredStale,
            (
                await store.UpdateMeshNodeAsync(
                    descriptor with
                    {
                        PlacementWeight = 75,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.IgnoredStale,
            (
                await store.UpdateMeshNodeAsync(
                    descriptor with
                    {
                        DescriptorRevision = 2,
                        ApplicationVersion = 2,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await store.UpdateMeshNodeAsync(
                    descriptor with
                    {
                        DescriptorRevision = 2,
                        PlacementWeight = 75,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        var current = Assert.Single(
            (await store.ListMeshNodesAsync("mesh", default)).Items,
            value => value.Rid == RoutingId.From("descriptor-node")
        );
        Assert.Equal(2UL, current.DescriptorRevision);
        Assert.Equal(75, current.PlacementWeight);
    }

    [Fact]
    public async Task Aggregate_prepare_is_idempotent_only_for_exact_canonical_request()
    {
        var store = new ZLinkInMemoryLocationStore();
        var source = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("aggregate-source", TimeSpan.FromMinutes(1))
        );
        var target = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("aggregate-target", TimeSpan.FromMinutes(1))
        );
        var sourceDescriptor = new ZLinkMeshNodeDescriptorKey(
            "mesh",
            RoutingId.From("aggregate-source")
        );
        var targetDescriptor = new ZLinkMeshNodeDescriptorKey(
            "mesh",
            RoutingId.From("aggregate-target")
        );
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("aggregate-source", source.Token),
            ZLinkLocationWriteIntent.NewClaim
        );
        await store.UpdateMeshNodeAsync(
            AuthorityDescriptor("aggregate-target", target.Token),
            ZLinkLocationWriteIntent.NewClaim
        );

        var key = new ZLinkAuthorityKey("actor:mesh:aggregate-1");
        var actor = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "Game.Actor",
            "aggregate-1",
            "entry-source",
            1,
            ZLinkSpotKind.Entry,
            source.Token.OwnerId,
            (ulong)source.Token.LeaseGeneration,
            sourceDescriptor.MeshName,
            sourceDescriptor.Rid,
            1
        );
        var sourcePayload = ZLinkActorAuthorityPayloadCodec.Encode(actor);
        var creation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation(key.Value, sourceDescriptor, source.Token, capacityDelta: 1)
            )
        );
        var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(creation.Reservation, sourcePayload)
        );
        var participant = new ZLinkAggregateParticipant(
            key,
            ready.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            sourcePayload,
            new byte[] { 0x03 }
        );
        var request = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            [participant],
            Enumerable.Repeat((byte)0x5a, 32).ToArray(),
            targetDescriptor,
            1,
            ActorCapacity(),
            target.Token
        );

        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await store.PrepareAggregateAsync(request)
        );
        Assert.True(
            prepared.TargetAuthorityOwnerGenerations.TryGetValue(
                key,
                out var reservedTargetGeneration
            )
        );
        Assert.True(reservedTargetGeneration > ready.Snapshot.AuthorityOwnerGeneration);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await store.PrepareAggregateAsync(
                request with
                {
                    Participants =
                    [
                        participant with
                        {
                            AuthorityPayload = participant.AuthorityPayload.ToArray(),
                            MembershipMutation = participant.MembershipMutation.ToArray(),
                        },
                    ],
                    InventoryDigest = request.InventoryDigest.ToArray(),
                }
            )
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await store.PrepareAggregateAsync(
                request with
                {
                    Participants =
                    [
                        participant with
                        {
                            AuthorityPayload = ZLinkActorAuthorityPayloadCodec.Encode(
                                actor with
                                {
                                    State = ZLinkActorAuthorityState.Closing,
                                }
                            ),
                        },
                    ],
                }
            )
        );

        var acceptedReply = new ZLinkRelocationCompletionEntry(
            key.Value,
            "00000000000000010000000000000002",
            2,
            "",
            new(
                source.Token.OwnerId,
                checked((ulong)source.Token.LeaseGeneration),
                sourceDescriptor.Rid.ToHex(),
                1
            ),
            ZLinkRelocationCompletionDelivery.Accepted
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await store.CommitAggregateAsync(prepared.Fence, [acceptedReply], default)
        );
        var identity = new ZLinkRelocationReplyRow(
            request.AggregateId,
            target.Token,
            acceptedReply
        );
        var acceptedRow = Assert.IsType<ZLinkRelocationReplyRow>(
            await store.UpdateRelocationReplyAsync(identity, identity, default)
        );
        Assert.Equal(identity, acceptedRow);
        Assert.Equal(ZLinkRelocationCompletionDelivery.Accepted, acceptedRow.Entry.Delivery);
        var pendingRow = acceptedRow with
        {
            Entry = acceptedRow.Entry with
            {
                Delivery = ZLinkRelocationCompletionDelivery.Pending,
                Reply = "AQID",
            },
        };
        Assert.Equal(
            pendingRow,
            await store.UpdateRelocationReplyAsync(acceptedRow, pendingRow, default)
        );
        var terminalRow = pendingRow with
        {
            Entry = pendingRow.Entry with
            {
                Delivery = ZLinkRelocationCompletionDelivery.TerminalReceived,
            },
        };
        Assert.Equal(
            terminalRow,
            await store.UpdateRelocationReplyAsync(pendingRow, terminalRow, default)
        );
        var recovered = Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await store.PrepareAggregateAsync(request)
        );
        Assert.Equal(reservedTargetGeneration, recovered.TargetAuthorityOwnerGenerations[key]);
        var committedAuthority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        Assert.Equal(
            reservedTargetGeneration,
            committedAuthority.Snapshot.AuthorityOwnerGeneration
        );
        Assert.Equal(
            (0L, 0L),
            await store.GetPlacementCapacityUsageAsync(
                sourceDescriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                targetDescriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
    }

    [Fact]
    public async Task Aggregate_preserve_normalization_accepts_only_zero_capacity_delta()
    {
        var store = new ZLinkInMemoryLocationStore();
        var owner = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync("aggregate-owner", TimeSpan.FromMinutes(1))
        );
        var target = AuthorityDescriptor("aggregate-owner", owner.Token);
        var descriptor = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid);
        await store.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);

        var key = new ZLinkAuthorityKey("actor:mesh:aggregate-preserve");
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                ObjectReservation(key.Value, descriptor, owner.Token, capacityDelta: 1)
            )
        );
        var ready = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reservation.Reservation, new byte[] { 0x01 })
        );
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                ZLinkActorAuthorityState.Ready,
                "Game.Actor",
                "aggregate-preserve",
                target.EntrySpotId!,
                1,
                ZLinkSpotKind.Entry,
                owner.Token.OwnerId,
                checked((ulong)owner.Token.LeaseGeneration),
                target.MeshName,
                target.Rid,
                target.LifecycleGeneration
            )
        );
        var request = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            [
                new ZLinkAggregateParticipant(
                    key,
                    ready.Snapshot.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            Enumerable.Repeat((byte)0x5a, 32).ToArray(),
            descriptor,
            target.LifecycleGeneration,
            new ZLinkCapacityVector(0, 0, null),
            owner.Token
        );

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store
                .PrepareAggregateAsync(
                    request with
                    {
                        Participants =
                        [
                            request.Participants[0] with
                            {
                                MembershipMutation = new byte[] { 0x01 },
                            },
                        ],
                    }
                )
                .AsTask()
        );

        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await store.PrepareAggregateAsync(request)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await store.CommitAggregateAsync(prepared.Fence)
        );
        var normalized = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(key)
        );
        Assert.Equal(payload, normalized.Snapshot.Payload.ToArray());
        Assert.Equal(owner.Token.OwnerId, normalized.Snapshot.OwnerId);
        Assert.Equal(
            (0L, 1L),
            await store.GetPlacementCapacityUsageAsync(
                descriptor,
                ZLinkPlacementObjectKind.Actor,
                "Game.Actor"
            )
        );
    }

    [Fact]
    public void PublicRelocationContractsMatchTargetShape()
    {
        Assert.Contains(
            typeof(IZLinkRelocationRepository).GetMethods(),
            static method => method.Name == "PutRelocationAsync"
        );
        Assert.Contains(
            typeof(IZLinkLocationRepository).GetMethods(),
            static method => method.Name == "PrepareAggregateAsync"
        );
        Assert.Contains(
            typeof(IZLinkFrameworkOptions).GetMethods(),
            static method => method.Name == "AddRelocationStore"
        );
        Assert.Equal(
            typeof(ValueTask<byte[]>),
            typeof(IZLinkActorRelocationAdapter<>).GetMethod("CaptureAsync")!.ReturnType
        );
        Assert.Equal(
            typeof(ValueTask),
            typeof(IZLinkSpotRelocationAdapter<>).GetMethod("RestoreAsync")!.ReturnType
        );
        Assert.Contains(
            typeof(IZLinkMeshObjectServerBuilder).GetMethods(),
            static method => method.Name == "AddSpotFactory" && method.GetParameters().Length == 2
        );
        Assert.True(
            typeof(IZLinkActorFactory).IsAssignableFrom(
                typeof(IZLinkActorFactory<TestRelocatableActor>)
            )
        );
    }

    [Fact]
    public void RelocationStoreRegistrationIsSeparateAndSingle()
    {
        var registration = new ZLinkFrameworkRegistration();
        var options = new ZLinkFrameworkOptionsBuilder(registration);
        var relocation = new RecordingRelocationStore();

        options.AddRelocationStore(relocation);

        Assert.Same(relocation, registration.Locations.RelocationStoreInstance);
        Assert.IsType<ZLinkProviderRelocationRepository>(
            registration.Locations.ResolveRelocationStore()
        );
        Assert.Null(registration.Locations.StoreInstance);
        Assert.Throws<ZLinkConfigurationException>(() =>
            options.AddRelocationStore(new RecordingRelocationStore())
        );
    }

    [Fact]
    public void InstanceSpotFactoryDoesNotRequireRelocationStoreBeforeRuntimeStartup()
    {
        var registration = NewObjectServerRegistration(out var server);
        var options = new ZLinkFrameworkOptionsBuilder(registration);
        options.UseTestLocationStore();
        server.AddInstanceSpotFactory<TestInstanceSpot>(
            "Game.Session",
            factory => factory.DisableRelocation()
        );

        ZLinkFrameworkRegistrationValidator.Validate(registration);
    }

    [Fact]
    public void RecreateAndSnapshotPoliciesDoNotRequireRelocationStore()
    {
        var disabled = NewObjectServerRegistration(out var disabledServer);
        var disabledOptions = new ZLinkFrameworkOptionsBuilder(disabled);
        disabledOptions.UseTestLocationStore();
        disabledServer.AddSpotFactory<TestRelocatableSpot>(
            "Game.DisabledRoom",
            factory => factory.DisableRelocation()
        );
        ZLinkFrameworkRegistrationValidator.Validate(disabled);

        foreach (var policyKind in new byte[] { 1, 2 })
        {
            var registration = NewObjectServerRegistration(out var server);
            var options = new ZLinkFrameworkOptionsBuilder(registration);
            options.UseTestLocationStore();
            server.AddActorFactory<TestRelocatableActor, TestRelocatableActorFactory>(
                $"Game.Actor.{policyKind}",
                factory =>
                {
                    if (policyKind == 1)
                        factory.RecreateOnRelocation();
                    else
                        factory.PreserveStateWith<TestActorRelocationAdapter>();
                }
            );

            ZLinkFrameworkRegistrationValidator.Validate(registration);
        }
    }

    [Fact]
    public void RegisteredRelocationStoreSatisfiesDurableObjectServerRequirement()
    {
        var registration = NewObjectServerRegistration(out var server);
        var options = new ZLinkFrameworkOptionsBuilder(registration);
        options.UseTestLocationStore();
        options.AddRelocationStore(new RecordingRelocationStore());
        server.AddInstanceSpotFactory<TestInstanceSpot>(
            "Game.Session",
            factory => factory.DisableRelocation()
        );

        ZLinkFrameworkRegistrationValidator.Validate(registration);
    }

    private static ZLinkFrameworkRegistration NewObjectServerRegistration(
        out IZLinkMeshObjectServerBuilder server
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        var node = new ZLinkFrameworkOptionsBuilder(registration)
            .AddRouteMesh("objects")
            .Listen("inproc://objects");
        server = node.Objects().Server();
        return registration;
    }

    [Fact]
    public void ObjectServerRegistrationKeepsExecutionModePolicyAndAdapterTogether()
    {
        var registration = new ZLinkSpotNodeRegistration { SpotNodeName = "objects" };
        IZLinkMeshObjectServerBuilder builder = new ZLinkMeshNodeBuilder(registration)
            .Objects()
            .Server();

        builder.AddSpotFactory<TestRelocatableSpot>(
            "room",
            factory =>
                factory
                    .StableTypeLimit(100)
                    .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                    .PreserveStateWith<TestSpotRelocationAdapter>()
        );

        var relocation = registration.SpotRelocations["room"];
        Assert.Equal(typeof(TestRelocatableSpot), relocation.InstanceType);
        Assert.Equal((byte)2, relocation.PolicyKind);
        Assert.Equal(typeof(TestSpotRelocationAdapter), relocation.AdapterType);
        Assert.Equal(100, relocation.Placement.MaxActiveObjects);
        var factoryOptions = registration.UserSpotFactoryOptions[typeof(TestRelocatableSpot)];
        Assert.Equal(100, factoryOptions.StableTypeLimit);
        Assert.Equal(ZLinkUserSpotExecutionMode.SpotWide, factoryOptions.ExecutionMode);
    }

    [Fact]
    public void DescriptorConfigurationKeepsHostAndNodePlacementFields()
    {
        var registration = new ZLinkFrameworkRegistration();
        var options = new ZLinkFrameworkOptionsBuilder(registration)
        {
            ApplicationVersion = 42,
            MaintenanceWave = "wave-blue",
        };
        var node = options.AddRouteMesh("objects");
        node.SetPlacementWeight(75)
            .SetActorLimit(500)
            .SetSpotLimit(500)
            .SetActivationConcurrency(25);
        node.Objects()
            .Server()
            .AddActorFactory<TestRelocatableActor, TestRelocatableActorFactory>(
                "Game.Actor",
                factory => factory.RecreateOnRelocation()
            );

        Assert.Equal(42, registration.ApplicationVersion);
        Assert.Equal("wave-blue", registration.MaintenanceWave);
        var configured = registration.SpotNodes["objects"];
        Assert.Equal(ZLinkMeshNodeObjectRole.Server, configured.ObjectRole);
        Assert.Equal(75, configured.PlacementWeight);
        Assert.Equal(500, configured.ActorLimit);
        Assert.Equal(500, configured.SpotLimit);
        Assert.Equal(25, configured.ActivationConcurrencyLimit);
        Assert.Throws<ZLinkConfigurationException>(() => node.Objects().Client());
    }

    [Fact]
    public void ExactCapacityLimitsAllowUnlimitedPopulationAndRejectInvalidValues()
    {
        var registration = new ZLinkFrameworkRegistration();
        var options = new ZLinkFrameworkOptionsBuilder(registration);
        var node = options.AddRouteMesh("objects");

        node.SetActorLimit(0);
        node.SetSpotLimit(0);
        Assert.Throws<ZLinkConfigurationException>(() => node.SetActorLimit(-1));
        Assert.Throws<ZLinkConfigurationException>(() => node.SetSpotLimit(-1));
        Assert.Throws<ZLinkConfigurationException>(() => node.SetActivationConcurrency(0));
        Assert.Throws<ZLinkConfigurationException>(() => node.SetActivationConcurrency(-1));

        var configured = registration.SpotNodes["objects"];
        Assert.Equal(0, configured.ActorLimit);
        Assert.Equal(0, configured.SpotLimit);
    }

    [Fact]
    public void AggregateEnvelopePreservesAcceptedQueueAndLogicalTimers()
    {
        var envelope = CreateEnvelope();

        var restored = ZLinkRelocationEnvelopeCodec.Decode(
            ZLinkRelocationEnvelopeCodec.Encode(envelope)
        );

        Assert.Equal(envelope.AggregateId, restored.AggregateId);
        Assert.Equal(envelope.AggregateGeneration, restored.AggregateGeneration);
        Assert.Equal(2, restored.Participants.Count);
        var spot = restored.Participants[0];
        Assert.Equal(ZLinkPlacementObjectKind.UserSpot, spot.ObjectKind);
        Assert.Equal(
            new ulong[] { 41, 42 },
            spot.AcceptedJobs.Select(static job => job.AcceptedSequence)
        );
        Assert.Equal(new byte[] { 4, 1 }, spot.AcceptedJobs[0].Payload.ToArray());
        Assert.Equal("heartbeat", spot.LogicalTimers[0].TimerId);
        Assert.Equal(5_000, spot.LogicalTimers[0].PeriodMilliseconds);
        Assert.Equal(new byte[] { 7, 7 }, restored.Participants[1].ApplicationState.ToArray());
    }

    [Fact]
    public void AggregateEnvelopeRoundTripsTenThousandParticipants()
    {
        var envelope = CreateLargeEnvelope(10_000);

        var encoded = ZLinkRelocationEnvelopeCodec.Encode(envelope);
        var restored = ZLinkRelocationEnvelopeCodec.Decode(encoded);

        Assert.Equal(10_000, restored.Participants.Count);
        Assert.Equal("actor:bulk:0", restored.Participants[0].AuthorityKey.Value);
        Assert.Equal("actor:bulk:9999", restored.Participants[^1].AuthorityKey.Value);
        Assert.Equal(envelope.InventoryDigest, restored.InventoryDigest);
    }

    [Fact]
    public void AggregateEnvelopeRejectsParticipantCountBeyondRemainingBytes()
    {
        var encoded = ZLinkRelocationEnvelopeCodec.Encode(CreateLargeEnvelope(1));
        const int participantCountOffset =
            sizeof(uint) + sizeof(ushort) + 16 + sizeof(ulong) + sizeof(int) + 32;
        BinaryPrimitives.WriteInt32LittleEndian(
            encoded.AsSpan(participantCountOffset, sizeof(int)),
            int.MaxValue
        );

        Assert.Throws<InvalidDataException>(() => ZLinkRelocationEnvelopeCodec.Decode(encoded));
    }

    [Fact]
    public void SpotAcceptedJournalPreservesRouteIdentityMetadataAndParts()
    {
        using var received = new ZLinkBackendRouteReceived(
            [
                new Message((ReadOnlySpan<byte>)new byte[] { 1, 2 }),
                new Message((ReadOnlySpan<byte>)new byte[] { 3 }),
            ],
            RoutingId.From("source-node"),
            "spot-7",
            44,
            reply: null,
            wireMetadata: new Pb.MetadataFrame
            {
                Items =
                {
                    new Pb.MetadataEntry { Key = "trace", Value = "abc" },
                },
            },
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            messageFollowHopCount: 2,
            sourceNodeGeneration: 15,
            requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                16,
                RoutingId.From("source-node"),
                15
            )
        );

        var restored = ZLinkSpotAcceptedJournal.Decode(ZLinkSpotAcceptedJournal.Encode(received));

        Assert.Equal(RoutingId.From("source-node"), restored.SourceNodeRid);
        Assert.Equal<ulong>(15, restored.SourceNodeGeneration);
        Assert.Equal(
            new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                16,
                RoutingId.From("source-node"),
                15
            ),
            restored.RequestSource
        );
        Assert.Equal("spot-7", restored.SpotId);
        Assert.Equal<ulong?>(44, restored.RequestSequence);
        Assert.Equal<ulong>(0, restored.ReplyRouteId);
        Assert.Equal(new MeshOperationId(11, 44), restored.OperationId);
        Assert.Equal<ulong>(12, restored.TargetNodeGeneration);
        Assert.Equal<ulong>(13, restored.AuthorityOwnerGeneration);
        Assert.Equal<ulong>(14, restored.OwnerLeaseGeneration);
        Assert.Equal<byte>(2, restored.MessageFollowHopCount);
        Assert.Contains(
            restored.Metadata!.Items,
            static item => item.Key == "trace" && item.Value == "abc"
        );
        Assert.Equal(new byte[] { 1, 2 }, restored.Parts[0].ToArray());
        Assert.Equal(new byte[] { 3 }, restored.Parts[1].ToArray());
    }

    [Fact]
    public void SpotAcceptedJournalTreatsNodeOriginAsAbsentSourceSpot()
    {
        using var received = new ZLinkBackendRouteReceived(
            [Message.From(new byte[] { 1 })],
            RoutingId.From("source-node"),
            string.Empty,
            requestSeq: null,
            reply: null,
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            sourceNodeGeneration: 15,
            requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                16,
                RoutingId.From("source-node"),
                15
            )
        );

        var restored = ZLinkSpotAcceptedJournal.Decode(ZLinkSpotAcceptedJournal.Encode(received));

        Assert.Null(restored.SpotId);
        Assert.Equal(new byte[] { 1 }, restored.Parts.Single().ToArray());
    }

    [Fact]
    public void SpotAcceptedJournalRejectsReceiverLocalReplyCorrelation()
    {
        var rejectedPart = Message.From(new byte[] { 1 });
        var rejected = new ZLinkBackendRouteReceived(
            [rejectedPart],
            RoutingId.From("source-node"),
            "spot-7",
            44,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            sourceNodeGeneration: 15,
            requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                16,
                RoutingId.From("source-node"),
                15
            )
        );

        Assert.Throws<InvalidOperationException>(() =>
            ZLinkSpotAcceptedJournal.CaptureOrDispose(rejected, 45)
        );
        Assert.True(MessageTestAssertions.IsDisposed(rejectedPart));

        using var received = new ZLinkBackendRouteReceived(
            [Message.From(new byte[] { 2 })],
            RoutingId.From("source-node"),
            "spot-7",
            44,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            sourceNodeGeneration: 15,
            requestSource: new ZLinkServiceWireCodec.RequestSourceFence(
                "source-owner",
                16,
                RoutingId.From("source-node"),
                15
            )
        );
        var restored = ZLinkSpotAcceptedJournal.Decode(
            ZLinkSpotAcceptedJournal.CaptureOrDispose(received, 44)
        );
        Assert.Equal<ulong>(44, restored.ReplyRouteId);
        Assert.Equal(new MeshOperationId(11, 44), restored.OperationId);
    }

    [Fact]
    public void SpotAcceptedJournalRejectsMissingIngressSourceFence()
    {
        using var received = new ZLinkBackendRouteReceived(
            [Message.From(new byte[] { 2 })],
            RoutingId.From("source-node"),
            "spot-7",
            44,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            sourceNodeGeneration: 15
        );

        Assert.Throws<InvalidOperationException>(() =>
            ZLinkSpotAcceptedJournal.Encode(received, 44)
        );
    }

    [Fact]
    public void CanonicalAcceptedJobsPreserveIngressFenceWhenDescriptorChanges()
    {
        var ingress = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            16,
            RoutingId.From("source-node"),
            15
        );
        var journal = CaptureAcceptedSpotJournal(ingress);

        var changedDescriptor = ingress with
        {
            OwnerId = "replacement-owner",
            LeaseGeneration = 17,
        };
        var job = Assert.Single(
            ZLinkSpotRetireScheduler.ResolveFrozenAcceptedJobs([
                new ZLinkAcceptedWorkRecord(1, journal),
            ])
        );

        Assert.NotEqual(changedDescriptor.OwnerId, job.RequestSource!.OwnerId);
        Assert.Equal(ingress.OwnerId, job.RequestSource.OwnerId);
        Assert.Equal(ingress.LeaseGeneration, job.RequestSource.OwnerLeaseGeneration);
    }

    [Fact]
    public void CanonicalAcceptedJobsDoNotRequireDescriptorAfterIngress()
    {
        var ingress = new ZLinkServiceWireCodec.RequestSourceFence(
            "source-owner",
            16,
            RoutingId.From("source-node"),
            15
        );
        var journal = CaptureAcceptedSpotJournal(ingress);
        ZLinkServiceWireCodec.RequestSourceFence? currentDescriptor = null;

        var job = Assert.Single(
            ZLinkSpotRetireScheduler.ResolveFrozenAcceptedJobs([
                new ZLinkAcceptedWorkRecord(1, journal),
            ])
        );

        Assert.Null(currentDescriptor);
        Assert.Equal(ingress.OwnerId, job.RequestSource!.OwnerId);
        Assert.Equal(ingress.NodeGeneration, job.RequestSource.NodeGeneration);
    }

    private static byte[] CaptureAcceptedSpotJournal(
        ZLinkServiceWireCodec.RequestSourceFence requestSource
    )
    {
        using var received = new ZLinkBackendRouteReceived(
            [Message.From(new byte[] { 2 })],
            requestSource.NodeRid,
            "spot-7",
            44,
            static _ => SubmitResult.Ok,
            operationId: new MeshOperationId(11, 44),
            targetNodeGeneration: 12,
            authorityOwnerGeneration: 13,
            ownerLeaseGeneration: 14,
            sourceNodeGeneration: requestSource.NodeGeneration,
            requestSource: requestSource
        );
        return ZLinkSpotAcceptedJournal.Encode(received, 44);
    }

    [Fact]
    public async Task AggregateRelocationPublishesWholeSpotParticipantsWithOneCommit()
    {
        var authority = new RecordingAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            authority
        );
        var envelope = CreateEnvelope();
        var request = new ZLinkAggregateRelocationRequest(
            envelope.AggregateId,
            envelope.AggregateGeneration,
            1,
            envelope
                .Participants.Select(participant => new ZLinkAggregateRelocationParticipant(
                    participant,
                    $"v-{participant.AuthorityKey.Value}",
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    AggregateFixturePayload(participant, AggregateSourceFence()),
                    new byte[] { 7 }
                ))
                .ToArray(),
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("aggregate-target")),
            1,
            new ZLinkCapacityVector(
                1,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, "room", 1)
            ),
            new ZLinkLocationOwnerToken("aggregate-target", 17),
            AggregateSourceFence()
        );

        var published = await coordinator.PublishAsync(request);

        Assert.Equal(envelope.AggregateId, published.Fence.AggregateId);
        Assert.Equal(2, authority.PublishedCount);
        var prepared = Assert.IsType<ZLinkAggregatePrepareRequest>(authority.PreparedRequest);
        foreach (var participant in request.Participants)
        {
            var preparedParticipant = Assert.Single(
                prepared.Participants,
                candidate => candidate.Key == participant.Envelope.AuthorityKey
            );
            Assert.Equal(
                participant.ApplicationAuthorityPayload.ToArray(),
                preparedParticipant.AuthorityPayload.ToArray()
            );
            var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await authority.ReadAuthorityAsync(participant.Envelope.AuthorityKey)
            );
            Assert.Equal(envelope.AggregateId, read.Snapshot.Relocation?.RelocationId);
            Assert.Equal(
                AggregateFixturePayload(
                    participant.Envelope,
                    new ZLinkAuthorityRelocation.Fence(
                        request.TargetDescriptor.Rid.ToHex(),
                        request.TargetDescriptorLifecycleGeneration,
                        request.TargetOwner.OwnerId,
                        (ulong)request.TargetOwner.LeaseGeneration
                    )
                ),
                read.Snapshot.Payload.ToArray()
            );
        }
        var prepareSequence = authority
            .Events.Single(static item => item.Name == "prepare")
            .Sequence;
        Assert.True(
            authority.Events.Single(static item => item.Name == "commit").Sequence > prepareSequence
        );
        Assert.Equal(
            ZLinkAggregateInventoryDigest.Compute(request.Participants),
            published.Envelope.InventoryDigest.ToArray()
        );
    }

    [Fact]
    public async Task AggregateRelocationCoordinatorPublishesTenThousandParticipants()
    {
        var authority = new RecordingAuthorityStore();
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            authority
        );
        var envelope = CreateLargeEnvelope(10_000);
        var request = new ZLinkAggregateRelocationRequest(
            envelope.AggregateId,
            envelope.AggregateGeneration,
            1,
            envelope
                .Participants.Select(participant => new ZLinkAggregateRelocationParticipant(
                    participant,
                    $"v-{participant.AuthorityKey.Value}",
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    AggregateFixturePayload(participant, AggregateSourceFence()),
                    ReadOnlyMemory<byte>.Empty
                ))
                .ToArray(),
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("aggregate-target")),
            1,
            new ZLinkCapacityVector(10_000, 0, null),
            new ZLinkLocationOwnerToken("aggregate-target", 17),
            AggregateSourceFence()
        );

        var published = await coordinator.PublishAsync(request);

        Assert.Equal(10_000, authority.PublishedCount);
        Assert.Equal(10_000, published.Envelope.Participants.Count);
        Assert.Equal(
            ZLinkAggregateInventoryDigest.Compute(request.Participants),
            published.Envelope.InventoryDigest.ToArray()
        );
    }

    [Fact]
    public async Task AggregatePrepareGenerationExhaustionIsImmediateAndStable()
    {
        var authority = new RecordingAuthorityStore
        {
            AggregatePrepareResult = new ZLinkAggregatePrepareResult.GenerationExhausted(),
        };
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            authority
        );

        await Assert.ThrowsAsync<ZLinkAuthorityGenerationExhaustedException>(() =>
            coordinator.PublishAsync(CreateAggregateRelocationRequest(CreateEnvelope())).AsTask()
        );

        Assert.Equal(1, authority.Events.Count(static item => item.Name == "prepare"));
        Assert.Equal(0, authority.PublishedCount);
        Assert.Contains(authority.Events, static item => item.Name == "abort");
    }

    [Fact]
    public async Task AggregateCommitGenerationExhaustionDoesNotRetry()
    {
        var authority = new RecordingAuthorityStore
        {
            AggregateCommitResult = ZLinkAggregateCommitResult.GenerationExhausted,
        };
        var coordinator = new ZLinkAggregateRelocationCoordinator(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            authority
        );
        await Assert.ThrowsAsync<ZLinkAuthorityGenerationExhaustedException>(() =>
            coordinator.PublishAsync(CreateAggregateRelocationRequest(CreateEnvelope())).AsTask()
        );

        Assert.Equal(1, authority.Events.Count(static item => item.Name == "commit"));
        Assert.Equal(0, authority.PublishedCount);
    }

    [Fact]
    public async Task RemoteStatefulDispatchRequiresObservedOwnerGeneration()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = NewNode(context, "authority-source");
        await using var target = NewNode(context, "authority-target");
        source.SetLocalOwnerLeaseGeneration(21);
        target.SetLocalOwnerLeaseGeneration(21);
        var suffix = Guid.NewGuid().ToString("N");
        var sourceEndpoint = $"inproc://authority-source-{suffix}";
        var targetEndpoint = $"inproc://authority-target-{suffix}";
        source.SetBind(sourceEndpoint);
        target.SetBind(targetEndpoint);
        source.ConnectPeer(targetEndpoint, target.RoutingId);
        target.ConnectPeer(sourceEndpoint, source.RoutingId);
        source.Start();
        target.Start();
        await WaitUntilAsync(() =>
            source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
        );

        var actor = target.CreateActor("authority-actor");
        DrainAndDispose(target);
        using var payload = Message.From(new byte[] { 9 });
        Assert.Equal(SubmitResult.NotFound, source.SendToActor(actor, [payload]));

        Assert.True(
            target.TryGetActorAuthority(
                actor,
                out var ownerGeneration,
                out var ownerLeaseGeneration
            )
        );
        Assert.Equal(21UL, ownerLeaseGeneration);
        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            ownerGeneration + 1,
            21
        );
        Assert.Equal(SubmitResult.Ok, source.SendToActor(actor, [payload]));
        await Task.Delay(50);
        using (var ready = new MeshReadyBatch())
        {
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(0, ready.Count);
        }

        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            ownerGeneration,
            20
        );
        Assert.Equal(SubmitResult.Ok, source.SendToActor(actor, [payload]));
        await Task.Delay(50);
        using (var ready = new MeshReadyBatch())
        {
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            Assert.Equal(0, ready.Count);
        }

        source.ObserveActorAuthority(
            actor,
            target.Status().LifecycleGeneration,
            ownerGeneration,
            21
        );
        Assert.Equal(SubmitResult.Ok, source.SendToActor(actor, [payload]));
        await WaitUntilAsync(() =>
        {
            using var ready = new MeshReadyBatch();
            target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
            return ready.Count == 1;
        });
    }

    private static ZLinkRelocationEnvelope CreateEnvelope()
    {
        var digest = Enumerable.Range(0, 32).Select(static value => (byte)value).ToArray();
        return new ZLinkRelocationEnvelope(
            Guid.Parse("9f952e1b-df66-42bd-84ee-47d48962937a"),
            3,
            digest,
            [
                new ZLinkRelocationParticipantEnvelope(
                    new ZLinkAuthorityKey("spot:mesh:room"),
                    ZLinkPlacementObjectKind.UserSpot,
                    5,
                    11,
                    new byte[] { 1, 2, 3 },
                    [
                        new ZLinkRelocationQueuedJob(41, new byte[] { 4, 1 }),
                        new ZLinkRelocationQueuedJob(42, new byte[] { 4, 2 }),
                    ],
                    [
                        new ZLinkRelocationLogicalTimer(
                            "heartbeat",
                            1_900_000_000_000,
                            5_000,
                            new byte[] { 5 }
                        ),
                    ]
                ),
                new ZLinkRelocationParticipantEnvelope(
                    new ZLinkAuthorityKey("actor:mesh:user-7"),
                    ZLinkPlacementObjectKind.Actor,
                    8,
                    13,
                    new byte[] { 7, 7 },
                    [],
                    []
                ),
            ]
        );
    }

    private static Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec.FrozenRecord CreateMinimalCanonicalFrozenRecord() =>
        new(
            new Pb.FrozenRecord
            {
                Source = new()
                {
                    Case1 = new()
                    {
                        SourceNodeRid = ByteString.CopyFromUtf8("n"),
                        SourceNodeGeneration = 1,
                        SourceOwnerId = "o",
                        SourceOwnerLeaseGeneration = 1,
                    },
                },
                Body = new()
                {
                    Case7 = new()
                    {
                        ChannelName = "c",
                        Topic = "t",
                        PayloadDescriptor = new()
                        {
                            PacketName = "p",
                            ContentType = "application/octet-stream",
                        },
                    },
                },
            },
            ReadOnlyMemory<byte>.Empty
        );

    private static ZLinkRelocationEnvelope CreateLargeEnvelope(int participantCount)
    {
        var participants = new ZLinkRelocationParticipantEnvelope[participantCount];
        for (var index = 0; index < participantCount; index++)
        {
            participants[index] = new ZLinkRelocationParticipantEnvelope(
                new ZLinkAuthorityKey($"actor:bulk:{index}"),
                ZLinkPlacementObjectKind.Actor,
                checked((ulong)index + 1),
                checked((ulong)index + 1),
                new byte[] { (byte)(index % 251) },
                [],
                []
            );
        }
        return new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            SHA256.HashData([0x42, 0x55, 0x4c, 0x4b]),
            participants
        );
    }

    private static ZLinkRelocationPublicationRequest CreateRequest(
        ZLinkRelocationEnvelope envelope
    ) =>
        new(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey("room"),
            "v0",
            new byte[] { 8, 8 },
            envelope,
            new(TestAllocation().Descriptor.Rid.ToHex(), 1, "target-owner", 9, "v0"),
            new(TestAllocation().Descriptor.Rid.ToHex(), 1, "target-owner", 9, 1)
        );

    private static ZLinkPlacementAllocation TestAllocation() =>
        new(
            ZLinkPlacementAllocationState.Active,
            ZLinkPlacementObjectKind.Actor,
            "Test.Actor",
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("target")),
            1,
            ActorCapacity()
        );

    private static ZLinkObjectReservationRequest ObjectReservation(
        string authorityKey,
        ZLinkMeshNodeDescriptorKey descriptor,
        ZLinkLocationOwnerToken owner,
        int capacityDelta = 1,
        string stableType = "Game.Actor",
        ulong lifecycleGeneration = 1
    ) =>
        new(
            ZLinkPlacementObjectKind.Actor,
            new ZLinkAuthorityKey(authorityKey),
            stableType,
            System.Text.Encoding.UTF8.GetBytes(authorityKey),
            descriptor,
            lifecycleGeneration,
            owner,
            new byte[] { 0x10 },
            new ZLinkCapacityVector(capacityDelta, 0, null)
        );

    private static ZLinkMeshNodeDescriptor AuthorityDescriptor(
        string rid,
        ZLinkLocationOwnerToken owner,
        string stableType = "Game.Actor",
        int? activeLimit = null,
        int? pendingLimit = null,
        int placementWeight = 100
    ) =>
        new(
            "mesh",
            RoutingId.From(rid),
            LifecycleGeneration: 1,
            DescriptorRevision: 1,
            $"inproc://{rid}",
            new Dictionary<string, int>(StringComparer.Ordinal) { ["mesh"] = placementWeight },
            SecurityIdentity: string.Empty,
            OwnerId: owner.OwnerId,
            LeaseGeneration: owner.LeaseGeneration,
            UpdatedAt: DateTimeOffset.UtcNow
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    stableType,
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    HasSnapshotAdapter: false,
                    Limit: 0
                ),
            ],
            State = ZLinkFrameworkRuntimeState.Serving,
            EntrySpotId = $"{rid}-entry-00000000-0000-4000-8000-000000000001",
            Capacity = new(
                new ZLinkPopulationCapacity(0, 0, activeLimit ?? 10_000),
                new ZLinkPopulationCapacity(0, 0, 0),
                Array.Empty<ZLinkSpotTypeCapacity>()
            ),
        };

    private static ZLinkCapacityVector ActorCapacity() => new(1, 0, null);

    private static ZLinkManagedMeshNode NewNode(IContext context, string name)
    {
        var node = new ZLinkManagedMeshNode(context, "mesh");
        node.SetRoutingId(RoutingId.From(name));
        node.AddChannel("mesh");
        return node;
    }

    private static void DrainAndDispose(ZLinkManagedMeshNode node) => _ = DrainRecords(node);

    private static List<MeshReceiveRecord> DrainRecords(ZLinkManagedMeshNode node)
    {
        var records = new List<MeshReceiveRecord>();
        using var ready = new MeshReadyBatch();
        node.DrainReady(MeshReadyDomains.All, ready, RecvFlags.DontWait);
        for (var index = 0; index < ready.Count; index++)
        {
            using var claim = ready.TakeClaim(index);
            using var received = new MeshReceiveBatch();
            while (claim.Receive(received, RecvFlags.DontWait))
            {
                for (var record = 0; record < received.Count; record++)
                    records.Add(received[record]);
                received.Reset();
            }
        }
        return records;
    }

    private static async Task WaitUntilAsync(Func<bool> predicate)
    {
        // Native context startup can be serialized behind other aggregate
        // tests. Keep the admission assertion bounded, but use the same
        // 30-second aggregate startup budget as the other runtime fixtures.
        var deadline = Stopwatch.GetTimestamp() + (long)(Stopwatch.Frequency * 30);
        while (!predicate())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException();
            await Task.Delay(10);
        }
    }

    private sealed class RecordingRelocationStore
        : IZLinkRelocationRepository,
            IZLinkRelocationStore
    {
        internal Exception? DeleteFailure { get; init; }
        internal Dictionary<string, byte[]> Payloads { get; } = new(StringComparer.Ordinal);

        internal List<(long Sequence, string Name)> Events { get; } = [];

        internal void Seed(string reference, byte[] payload) => Payloads.Add(reference, payload);

        public ValueTask<ZLinkBlobPutResult> PutAsync(
            ZLinkBlobReference reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = DateTimeOffset.UtcNow;
            var expiresAt = now + retention;
            Events.Add((EventClock.Next(), "put"));
            if (Payloads.TryGetValue(reference.Value, out var current))
            {
                return ValueTask.FromResult<ZLinkBlobPutResult>(
                    current.AsSpan().SequenceEqual(payload.Span)
                        ? new ZLinkBlobPutResult.AlreadyStored(expiresAt, now)
                        : new ZLinkBlobPutResult.Conflict(now)
                );
            }
            Payloads.Add(reference.Value, payload.ToArray());
            return ValueTask.FromResult<ZLinkBlobPutResult>(
                new ZLinkBlobPutResult.Stored(expiresAt, now)
            );
        }

        public ValueTask<ZLinkBlobReadResult> ReadAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Events.Add((EventClock.Next(), "get"));
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkBlobReadResult>(
                Payloads.TryGetValue(reference.Value, out var payload)
                    ? new ZLinkBlobReadResult.Found(payload, now + TimeSpan.FromHours(24), now)
                    : new ZLinkBlobReadResult.Missing(now)
            );
        }

        public ValueTask<ZLinkBlobRenewResult> RenewAsync(
            ZLinkBlobReference reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkBlobRenewResult>(
                Payloads.ContainsKey(reference.Value)
                    ? new ZLinkBlobRenewResult.Renewed(now + retention, now)
                    : new ZLinkBlobRenewResult.Missing(now)
            );
        }

        public async ValueTask DeleteAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        )
        {
            _ = await DeleteRelocationAsync(reference.Value, cancellationToken)
                .ConfigureAwait(false);
        }

        public ValueTask<ZLinkRelocationStored> PutRelocationAsync(
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var bytes = payload.ToArray();
            var reference = Convert
                .ToHexString(System.Security.Cryptography.SHA256.HashData(bytes))
                .ToLowerInvariant();
            Payloads[reference] = bytes;
            Events.Add((EventClock.Next(), "put"));
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(
                new ZLinkRelocationStored(
                    reference,
                    ZLinkCrc32C.Compute(bytes),
                    now + retention,
                    now
                )
            );
        }

        public ValueTask<ZLinkRelocationStored> PutRelocationAtAsync(
            string reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var bytes = payload.ToArray();
            if (
                Payloads.TryGetValue(reference, out var current)
                && !current.AsSpan().SequenceEqual(bytes)
            )
                throw new InvalidDataException("Relocation reference collision.");
            Payloads[reference] = bytes;
            Events.Add((EventClock.Next(), "put"));
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(
                new ZLinkRelocationStored(
                    reference,
                    ZLinkCrc32C.Compute(bytes),
                    now + retention,
                    now
                )
            );
        }

        public ValueTask<ZLinkRelocationReadResult> GetRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Events.Add((EventClock.Next(), "get"));
            return ValueTask.FromResult<ZLinkRelocationReadResult>(
                Payloads.TryGetValue(reference, out var payload)
                    ? new ZLinkRelocationReadResult.Found(payload)
                    : new ZLinkRelocationReadResult.Missing()
            );
        }

        public ValueTask<ZLinkRelocationRenewResult> RenewRelocationAsync(
            string reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkRelocationRenewResult>(
                Payloads.ContainsKey(reference)
                    ? new ZLinkRelocationRenewResult.Renewed(now + retention, now)
                    : new ZLinkRelocationRenewResult.Missing()
            );
        }

        public ValueTask<ZLinkRelocationDeleteResult> DeleteRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            Events.Add((EventClock.Next(), "delete"));
            if (DeleteFailure is { } failure)
                return ValueTask.FromException<ZLinkRelocationDeleteResult>(failure);
            return ValueTask.FromResult(
                Payloads.Remove(reference)
                    ? ZLinkRelocationDeleteResult.Deleted
                    : ZLinkRelocationDeleteResult.Missing
            );
        }
    }

    private sealed class AsyncOnlyRelocationStore : IZLinkRelocationRepository
    {
        private readonly ConcurrentDictionary<string, byte[]> _payloads = new(
            StringComparer.Ordinal
        );
        private int _yieldCount;

        internal int YieldCount => Volatile.Read(ref _yieldCount);
        internal ConcurrentQueue<int> PayloadSizes { get; } = [];
        internal int FailRenewAt { get; set; }
        private int _renewCount;

        public async ValueTask<ZLinkRelocationStored> PutRelocationAsync(
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            await YieldAsync(cancellationToken);
            var bytes = payload.ToArray();
            var reference = Convert.ToHexString(SHA256.HashData(bytes));
            _payloads[reference] = bytes;
            PayloadSizes.Enqueue(bytes.Length);
            var now = DateTimeOffset.UtcNow;
            return new ZLinkRelocationStored(
                reference,
                ZLinkCrc32C.Compute(bytes),
                now + retention,
                now
            );
        }

        public async ValueTask<ZLinkRelocationStored> PutRelocationAtAsync(
            string reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            await YieldAsync(cancellationToken);
            var bytes = payload.ToArray();
            if (
                _payloads.TryGetValue(reference, out var current)
                && !current.AsSpan().SequenceEqual(bytes)
            )
                throw new InvalidDataException("Relocation reference collision.");
            _payloads[reference] = bytes;
            PayloadSizes.Enqueue(bytes.Length);
            var now = DateTimeOffset.UtcNow;
            return new ZLinkRelocationStored(
                reference,
                ZLinkCrc32C.Compute(bytes),
                now + retention,
                now
            );
        }

        public async ValueTask<ZLinkRelocationReadResult> GetRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        )
        {
            await YieldAsync(cancellationToken);
            return _payloads.TryGetValue(reference, out var payload)
                ? new ZLinkRelocationReadResult.Found(payload)
                : new ZLinkRelocationReadResult.Missing();
        }

        public async ValueTask<ZLinkRelocationRenewResult> RenewRelocationAsync(
            string reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            await YieldAsync(cancellationToken);
            if (FailRenewAt > 0 && Interlocked.Increment(ref _renewCount) == FailRenewAt)
                return new ZLinkRelocationRenewResult.Missing();
            var now = DateTimeOffset.UtcNow;
            return _payloads.ContainsKey(reference)
                ? new ZLinkRelocationRenewResult.Renewed(now + retention, now)
                : new ZLinkRelocationRenewResult.Missing();
        }

        public async ValueTask<ZLinkRelocationDeleteResult> DeleteRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        )
        {
            await YieldAsync(cancellationToken);
            return _payloads.TryRemove(reference, out _)
                ? ZLinkRelocationDeleteResult.Deleted
                : ZLinkRelocationDeleteResult.Missing;
        }

        private async ValueTask YieldAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Yield();
            Interlocked.Increment(ref _yieldCount);
        }
    }

    private sealed class RecordingAuthorityStore : ZLinkLocationStoreTestDouble
    {
        private readonly ConcurrentDictionary<string, ZLinkAuthoritySnapshot> _snapshots = new(
            StringComparer.Ordinal
        );
        private ZLinkAggregatePrepareRequest? _prepared;

        internal bool Conflict { get; set; }

        internal bool ThrowAfterCommit { get; init; }

        internal ZLinkAggregatePrepareResult? AggregatePrepareResult { get; init; }

        internal ZLinkAggregateCommitResult? AggregateCommitResult { get; init; }

        internal bool PublishFirstParticipantBeforePrepareConflict { get; init; }

        internal bool ThrowAfterPublishingAggregatePrepare { get; init; }

        internal bool ThrowBeforeConcurrentAggregateCommit { get; init; }

        private int _concurrentAggregateCommitPublished;
        private readonly object _aggregatePublicationGate = new();

        internal void Seed(ZLinkAuthorityKey key, ZLinkAuthoritySnapshot snapshot) =>
            _snapshots[key.Value] = snapshot;

        internal int PublishedCount => _snapshots.Count;
        internal ZLinkAggregatePrepareRequest? PreparedRequest => _prepared;
        internal Func<CancellationToken, Task>? BeforeRead { get; init; }
        internal int ReadFailuresRemaining { get; set; }
        private int _activeReads;
        private int _maximumConcurrentReads;

        internal int MaximumConcurrentReads => Volatile.Read(ref _maximumConcurrentReads);

        internal ConcurrentQueue<ZLinkAuthorityKey>? AuthorityReads { get; init; }

        internal List<(long Sequence, string Name)> Events { get; } = [];

        internal long ReplacementLeaseGeneration { get; init; }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                new ZLinkOwnerLeaseReadResult.Found(
                    new ZLinkLocationOwnerToken(ownerId, ReplacementLeaseGeneration),
                    now.AddMinutes(1),
                    now
                )
            );
        }

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (ThrowBeforeConcurrentAggregateCommit)
            {
                lock (_aggregatePublicationGate)
                {
                    if (_concurrentAggregateCommitPublished == 0)
                    {
                        Assert.NotNull(_prepared);
                        PublishAggregate(_prepared!);
                        _concurrentAggregateCommitPublished = 1;
                    }
                }
            }
            var active = Interlocked.Increment(ref _activeReads);
            var maximum = Volatile.Read(ref _maximumConcurrentReads);
            while (maximum < active)
            {
                var previous = Interlocked.CompareExchange(
                    ref _maximumConcurrentReads,
                    active,
                    maximum
                );
                if (previous == maximum)
                    break;
                maximum = previous;
            }
            AuthorityReads?.Enqueue(key);
            lock (Events)
                Events.Add((EventClock.Next(), "read"));
            try
            {
                if (ReadFailuresRemaining > 0)
                {
                    ReadFailuresRemaining--;
                    throw new IOException("The authority read result is indeterminate.");
                }
                if (BeforeRead is { } beforeRead)
                    await beforeRead(cancellationToken);
                return !_snapshots.TryGetValue(key.Value, out var snapshot)
                    ? new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)
                    : new ZLinkAuthorityReadResult.Found(snapshot);
            }
            finally
            {
                Interlocked.Decrement(ref _activeReads);
            }
        }

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            Events.Add((EventClock.Next(), "cas"));
            if (Conflict)
                return ValueTask.FromResult<ZLinkAuthorityCompareExchangeResult>(
                    new ZLinkAuthorityCompareExchangeResult.Conflict(
                        _snapshots.TryGetValue(key.Value, out var current)
                            ? new ZLinkAuthorityReadResult.Found(current)
                            : new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)
                    )
                );
            var put = Assert.IsType<ZLinkAuthorityMutation.Put>(mutation);
            if (put.ClearRelocation)
            {
                var previous = _snapshots[key.Value];
                Assert.Equal(previous.StoreVersion, expectedStoreVersion);
                _snapshots[key.Value] = previous with
                {
                    StoreVersion = "cleared",
                    Payload = put.Payload,
                    Relocation = null,
                };
                if (ThrowAfterCommit)
                    throw new IOException("The progress removal response was lost.");
                return ValueTask.FromResult<ZLinkAuthorityCompareExchangeResult>(
                    new ZLinkAuthorityCompareExchangeResult.Stored(_snapshots[key.Value])
                );
            }
            var targetOwner = put.TargetOwner ?? new ZLinkLocationOwnerToken("target-owner", 9);
            var snapshot = new ZLinkAuthoritySnapshot(
                "v1",
                put.Payload,
                1,
                1,
                targetOwner.OwnerId,
                targetOwner.LeaseGeneration,
                TestAllocation(),
                null,
                DateTimeOffset.UtcNow
            )
            {
                Relocation = put.Relocation,
            };
            _snapshots[key.Value] = snapshot;
            if (ThrowAfterCommit)
                throw new IOException("commit outcome unknown");
            return ValueTask.FromResult<ZLinkAuthorityCompareExchangeResult>(
                new ZLinkAuthorityCompareExchangeResult.Stored(snapshot)
            );
        }

        public override ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Events.Add((EventClock.Next(), "prepare"));
            if (AggregatePrepareResult is { } configured)
            {
                if (PublishFirstParticipantBeforePrepareConflict)
                {
                    var participant = request.Participants[0];
                    PublishParticipant(request, participant, 100);
                }
                return ValueTask.FromResult(configured);
            }
            _prepared = request;
            if (ThrowAfterPublishingAggregatePrepare)
            {
                PublishAggregate(request);
                throw new IOException("aggregate prepare response was lost");
            }
            if (ThrowBeforeConcurrentAggregateCommit)
                throw new IOException("aggregate prepare outcome was ambiguous");
            var generations = request
                .Participants.Select(
                    (participant, index) =>
                        new KeyValuePair<ZLinkAuthorityKey, ulong>(
                            participant.Key,
                            checked((ulong)(100 + index))
                        )
                )
                .ToDictionary(static pair => pair.Key, static pair => pair.Value);
            return ValueTask.FromResult<ZLinkAggregatePrepareResult>(
                new ZLinkAggregatePrepareResult.Prepared(
                    new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration)
                )
                {
                    TargetAuthorityOwnerGenerations = generations,
                }
            );
        }

        public override ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        )
        {
            Events.Add((EventClock.Next(), "commit"));
            Assert.NotNull(_prepared);
            if (AggregateCommitResult is { } configured)
                return ValueTask.FromResult(configured);
            PublishAggregate(_prepared!);
            return ValueTask.FromResult(ZLinkAggregateCommitResult.Committed);
        }

        private void PublishAggregate(ZLinkAggregatePrepareRequest request)
        {
            for (var index = 0; index < request.Participants.Count; index++)
                PublishParticipant(
                    request,
                    request.Participants[index],
                    checked((ulong)(100 + index))
                );
        }

        private void PublishParticipant(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateParticipant participant,
            ulong ownerGeneration
        )
        {
            var kind = participant.Key.Value.StartsWith("spot:", StringComparison.Ordinal)
                ? ZLinkPlacementObjectKind.UserSpot
                : ZLinkPlacementObjectKind.Actor;
            _snapshots[participant.Key.Value] = new ZLinkAuthoritySnapshot(
                $"v-{participant.Key.Value}-published",
                ZLinkAggregateParticipantPayload.Commit(
                    kind,
                    participant.OwnerTransition,
                    participant.AuthorityPayload.Span,
                    request.TargetOwner,
                    request.TargetDescriptor,
                    request.TargetDescriptorLifecycleGeneration
                ),
                1,
                ownerGeneration,
                request.TargetOwner.OwnerId,
                request.TargetOwner.LeaseGeneration,
                TestAllocation() with
                {
                    ObjectKind = kind,
                    Descriptor = request.TargetDescriptor,
                    DescriptorLifecycleGeneration = request.TargetDescriptorLifecycleGeneration,
                },
                null,
                DateTimeOffset.UtcNow
            )
            {
                Relocation = request.Relocation?.ProjectCommitted(),
            };
        }

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        )
        {
            Events.Add((EventClock.Next(), "abort"));
            _prepared = null;
            return ValueTask.FromResult(ZLinkAggregateAbortResult.Aborted);
        }
    }

    private static class EventClock
    {
        private static long _sequence;

        internal static long Next() => Interlocked.Increment(ref _sequence);
    }

    private sealed class TestRelocatableSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
    }

    private sealed class TestInstanceSpot : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context => null!;
    }

    private sealed class TestSpotRelocationAdapter
        : IZLinkSpotRelocationAdapter<TestRelocatableSpot>
    {
        public ValueTask<byte[]> CaptureAsync(
            TestRelocatableSpot spot,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            TestRelocatableSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class TestRelocatableActor(string actorId, IZLinkActorContext context)
        : IZLinkActor
    {
        public string ActorId { get; } = actorId;

        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class TestRelocatableActorFactory : IZLinkActorFactory<TestRelocatableActor>
    {
        public ValueTask<TestRelocatableActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new TestRelocatableActor(context.ActorId, context));
    }

    private sealed class TestActorRelocationAdapter
        : IZLinkActorRelocationAdapter<TestRelocatableActor>
    {
        public ValueTask<byte[]> CaptureAsync(
            TestRelocatableActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(Array.Empty<byte>());

        public ValueTask RestoreAsync(
            TestRelocatableActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class RecordingActorRelocationAdapter
        : IZLinkActorRelocationAdapter<TestRelocatableActor>
    {
        public byte[]? RestoredPayload { get; private set; }

        public ValueTask<byte[]> CaptureAsync(
            TestRelocatableActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new byte[] { 1, 2, 3 });

        public ValueTask RestoreAsync(
            TestRelocatableActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            RestoredPayload = payload.ToArray();
            return ValueTask.CompletedTask;
        }
    }

    private static ZLinkAuthorityRelocation.CoordinatorFence AggregateSourceFence() =>
        new(RoutingId.From("source").ToHex(), 1, "source-owner", 1, "v-source");

    private static ZLinkAggregateRelocationRequest CreateAggregateRelocationRequest(
        ZLinkRelocationEnvelope envelope
    ) =>
        new(
            envelope.AggregateId,
            envelope.AggregateGeneration,
            1,
            envelope
                .Participants.Select(participant => new ZLinkAggregateRelocationParticipant(
                    participant,
                    $"v-{participant.AuthorityKey.Value}",
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    AggregateFixturePayload(participant, AggregateSourceFence()),
                    ReadOnlyMemory<byte>.Empty
                ))
                .ToArray(),
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("aggregate-target")),
            1,
            new ZLinkCapacityVector(1, 1, null),
            new ZLinkLocationOwnerToken("aggregate-target", 17),
            AggregateSourceFence()
        );

    private static byte[] AggregateFixturePayload(
        ZLinkRelocationParticipantEnvelope participant,
        ZLinkAuthorityRelocation.Fence owner
    )
    {
        var node = RoutingId.FromHex(owner.NodeRid);
        return participant.ObjectKind == ZLinkPlacementObjectKind.UserSpot
            ? ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    "room",
                    participant.AuthorityKey.Value,
                    owner.OwnerId,
                    owner.OwnerLeaseGeneration,
                    "mesh",
                    node,
                    owner.NodeGeneration
                )
            )
            : ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Ready,
                    "player",
                    participant.AuthorityKey.Value,
                    "room",
                    5,
                    ZLinkSpotKind.User,
                    owner.OwnerId,
                    owner.OwnerLeaseGeneration,
                    "mesh",
                    node,
                    owner.NodeGeneration
                )
            );
    }

    private static TargetStage CreateTargetStageForHeldJournal() =>
        new(
            null!,
            null!,
            CreateEnvelope(),
            [],
            "room",
            "mesh",
            RoutingId.From("source"),
            1,
            new ZLinkLocationOwnerToken("source-owner", 1),
            string.Empty,
            "staging-root",
            1,
            TimeSpan.MaxValue,
            [],
            null!,
            new Dictionary<ZLinkActorId, ulong>(),
            1,
            2,
            "mesh",
            1,
            new("target-owner", 1),
            1
        )
        {
            SavedRecords = [],
        };

    private static (
        TargetStage Stage,
        (ZLinkRelocationEnvelope Envelope, ZLinkAuthorityEntry[] Authorities) Candidate
    ) CreateCanonicalPublishedReconciliationFixture()
    {
        var sourceRid = RoutingId.From("source");
        var targetRid = RoutingId.From("target");
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room");
        var authorityPayload = CanonicalFixtureAuthorityPayload();
        var participant = new ZLinkRelocationParticipantEnvelope(
            key,
            ZLinkPlacementObjectKind.UserSpot,
            5,
            11,
            new byte[] { 1 },
            [],
            []
        );
        var relocationParticipant = new ZLinkAggregateRelocationParticipant(
            participant,
            "v-source",
            ZLinkAuthorityGenerationTransition.NewOwner,
            authorityPayload,
            ReadOnlyMemory<byte>.Empty
        );
        var source = new ZLinkRelocationEnvelope(
            Guid.NewGuid(),
            1,
            ZLinkAggregateInventoryDigest.Compute([relocationParticipant]),
            [participant]
        );
        var canonical = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            source,
            "room",
            "Game.Room",
            targetRid,
            1
        );
        var decoded = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);
        Assert.True(Assert.Single(decoded.Participants).CompletionPayload.IsEmpty);
        var staged = decoded with
        {
            AggregateGeneration = 1,
            Participants =
            [
                decoded.Participants[0] with
                {
                    AuthorityKey = key,
                    ObjectKind = ZLinkPlacementObjectKind.UserSpot,
                    ObjectGeneration = 5,
                    AuthorityOwnerGeneration = 11,
                },
            ],
        };
        var allocation = new ZLinkPlacementAllocation(
            ZLinkPlacementAllocationState.Active,
            ZLinkPlacementObjectKind.UserSpot,
            "Game.Room",
            new ZLinkMeshNodeDescriptorKey("mesh", targetRid),
            1,
            new ZLinkCapacityVector(
                0,
                1,
                new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, "Game.Room", 1)
            )
        );
        var authority = new ZLinkAuthorityEntry(
            key,
            new ZLinkAuthoritySnapshot(
                "v-published",
                authorityPayload,
                5,
                12,
                "target-owner",
                1,
                allocation,
                null,
                DateTimeOffset.UtcNow
            )
            {
                Relocation = new ZLinkAuthorityRelocation(
                    decoded.AggregateId,
                    Pb.RelocationPhase.Committed,
                    AggregateSourceFence().Identity,
                    new(targetRid.ToHex(), 1, "target-owner", 1, 1),
                    AggregateSourceFence(),
                    Convert.ToHexString(decoded.InventoryDigest.Span).ToLowerInvariant(),
                    1
                ),
            }
        );
        var stage = CreateTargetStageForHeldJournal() with
        {
            Envelope = staged,
            SourceMeshName = "mesh",
            SourceNodeRid = sourceRid,
            SourceNodeLifecycleGeneration = 1,
            SourceOwner = new ZLinkLocationOwnerToken("source-owner", 1),
            SourceAuthorityOwnerGeneration = 11,
            TargetAuthorityOwnerGeneration = 12,
        };
        return (stage, (decoded, [authority]));
    }

    private static byte[] CanonicalFixtureAuthorityPayload() =>
        ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                "Game.Room",
                "room",
                "source-owner",
                1,
                "mesh",
                RoutingId.From("source"),
                1
            )
        );

    private static byte[] CanonicalFixtureRecovery() =>
        ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room"),
                ZLinkPlacementObjectKind.UserSpot,
                5,
                11,
                "v-source",
                "Game.Room",
                CanonicalFixtureAuthorityPayload(),
                ReadOnlyMemory<byte>.Empty
            )
        );
}
