using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ActorRelocationProtocolTests
{
    [Fact]
    public async Task Target_prepare_follows_relocation_flow_section_nine()
    {
        var source = RoutingId.From("source");
        var target = RoutingId.From("target");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new List<Guid>();
        var clock = new SpotRelocationSettlementTests.AdvancingClock();
        var gate = new ZLinkDrainAdmissionGate();
        var owner = new ZLinkCanonicalRelocationTargetOwner(
            target,
            1,
            gate,
            new(),
            "mesh",
            awaitTargetReady: (envelope, token) =>
            {
                entered.Add(envelope.AggregateId);
                return new ValueTask(release.Task.WaitAsync(token));
            }
        );
        Task Prepare(ulong id, CancellationToken token = default) =>
            owner
                .PrepareAsync(
                    new(
                        new(1, id),
                        1,
                        new("source", 1, source, 1, "v1"),
                        new(target, 1, "target", 1),
                        ZLinkRelocationRole.Source,
                        new(1, "Actor", "actor", 1, 1),
                        source,
                        1,
                        0,
                        0,
                        0,
                        1,
                        checked((ulong)clock.GetUtcNow().AddHours(1).ToUnixTimeMilliseconds())
                    ),
                    new(Guid.NewGuid(), 1, ReadOnlyMemory<byte>.Empty, []),
                    source,
                    new(clock),
                    token
                )
                .AsTask();

        var first = Prepare(1);
        using var stop = new CancellationTokenSource();
        var second = Prepare(2, stop.Token);
        try
        {
            Assert.Single(entered);
            stop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second);
            var pending = Prepare(4);
            Assert.False(pending.IsCompleted);
            clock.Advance(TimeSpan.FromHours(2));
            var expired = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending.WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, expired.Kind);
            Assert.False(first.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => first);
        }
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => Prepare(3));
        Assert.Equal(2, entered.Count);
        gate.ClaimShutdown();
        var stopped = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => Prepare(5));
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, stopped.Kind);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Target_inventory_follows_relocation_flow_section_nine(
        bool retained,
        bool failed
    )
    {
        var preparations = new ZLinkTargetPreparationRegistry();
        var source = RoutingId.From("source");
        ZLinkTargetPreparation Attempt(ulong id, params string[] actors) =>
            new(
                new(
                    new(1, id),
                    1,
                    new("source", 1, source, 1, "v1"),
                    new(RoutingId.From("target"), 1, "target", 1),
                    ZLinkRelocationRole.Source,
                    new(1, "Actor", actors[0], 1, 1),
                    source,
                    1,
                    0,
                    0,
                    0,
                    1,
                    1
                ),
                actors.Select(ZLinkActorAuthorityPayloadCodec.AuthorityKey).ToArray()
            );
        var a = Attempt(1, "x");
        var replacement = new ZLinkTargetPreparation(
            a.Prepare with
            {
                TargetAttemptGeneration = 2,
            },
            a.Keys
        );
        var b = Attempt(2, "x", "y");
        var c = Attempt(3, "y");
        Assert.Null(preparations.ClaimPreparation(a));
        Assert.Same(a, preparations.ClaimPreparation(b));
        var wait = a.WaitAsync(b, CancellationToken.None);
        Assert.Null(preparations.ClaimPreparation(c));
        Assert.False(wait.IsCompleted);
        var cleanup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Attach(
            cleanup.Task,
            () =>
            {
                observed.TrySetResult();
                return Task.CompletedTask;
            },
            () => retained
        );
        preparations.FinishPreparation(a);
        await observed.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.False(wait.IsCompleted);
        using var stop = new CancellationTokenSource();
        var observer = a.WaitAsync(b, stop.Token);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => observer);
        Assert.False(cleanup.Task.IsCompleted);
        if (!retained && !failed)
        {
            Assert.Null(preparations.ClaimPreparation(replacement));
            Assert.Same(replacement, preparations.ClaimPreparation(b));
        }
        if (failed)
            cleanup.SetException(new InvalidOperationException("Rollback failed."));
        else
            cleanup.SetResult();
        if (retained || failed)
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => wait);
            Assert.Contains(a.Prepare.RelocationId.ToString(), error.Message);
            Assert.Contains(b.Prepare.RelocationId.ToString(), error.Message);
            Assert.Contains(a.Keys[0].Value, error.Message);
            Assert.Same(a, preparations.ClaimPreparation(replacement));
            return;
        }
        await wait;
        Assert.Same(replacement, preparations.ClaimPreparation(b));
        preparations.FinishPreparation(replacement);
        Assert.Same(c, preparations.ClaimPreparation(b));
        preparations.FinishPreparation(c);
        Assert.Null(preparations.ClaimPreparation(b));
        preparations.FinishPreparation(b);
    }

    [Fact]
    public async Task Target_prepare_uses_command_40_deadline_instead_of_local_timeout()
    {
        var source = RoutingId.From("source");
        var target = RoutingId.From("target");
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(1, 2),
            1,
            new("source", 1, source, 1, "v1"),
            new(target, 1, "target", 1),
            ZLinkRelocationRole.Source,
            new(1, "Actor", "actor", 1, 1),
            source,
            1,
            0,
            0,
            0,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddDays(-1).ToUnixTimeMilliseconds())
        );
        var owner = new ZLinkCanonicalRelocationTargetOwner(
            target,
            1,
            new ZLinkDrainAdmissionGate(),
            new(),
            "mesh",
            awaitTargetReady: (_, token) =>
                token.IsCancellationRequested
                    ? ValueTask.FromCanceled(token)
                    : ValueTask.FromException(
                        new InvalidOperationException("Command 40 deadline was ignored.")
                    )
        );
        var lease = new ZLinkCanonicalRelocationPreparationLease();
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            owner
                .PrepareAsync(
                    prepare,
                    new ZLinkRelocationEnvelope(Guid.NewGuid(), 1, ReadOnlyMemory<byte>.Empty, []),
                    source,
                    lease,
                    CancellationToken.None
                )
                .AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.False(lease.IsPrepared);
    }

    [Theory]
    [InlineData((int)ZLinkObjectMaintenancePolicyKind.Recreate)]
    [InlineData((int)ZLinkObjectMaintenancePolicyKind.Snapshot)]
    public void Canonical_participant_recovery_preserves_maintenance_policy(
        int maintenancePolicyValue
    )
    {
        var maintenancePolicy = (ZLinkObjectMaintenancePolicyKind)maintenancePolicyValue;
        var recovery = CreateCanonicalParticipantRecovery(maintenancePolicy);

        var restored = ZLinkCanonicalParticipantRecoveryCodec.Decode(
            ZLinkCanonicalParticipantRecoveryCodec.Encode(recovery)
        );

        Assert.Equal(maintenancePolicy, restored.MaintenancePolicy);
    }

    [Fact]
    public void Legacy_v2_participant_recovery_keeps_policy_unspecified()
    {
        var encoded = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            CreateCanonicalParticipantRecovery(ZLinkObjectMaintenancePolicyKind.Recreate)
        );
        encoded[4] = 2;
        Array.Resize(ref encoded, encoded.Length - 1);

        var restored = ZLinkCanonicalParticipantRecoveryCodec.Decode(encoded);

        Assert.Equal(ZLinkObjectMaintenancePolicyKind.Unspecified, restored.MaintenancePolicy);
    }

    [Fact]
    public void Legacy_participant_recovery_rejects_embedded_remote_join_payload()
    {
        var recovery = CreateCanonicalParticipantRecovery(
            ZLinkObjectMaintenancePolicyKind.Recreate
        );
        var sourceFence = new ZLinkActorRelocationSourceFence(
            "source-owner",
            3,
            RoutingId.From("source"),
            7
        );
        var versionOneFence = ZLinkActorRelocationSourceFenceCodec.Encode(sourceFence);
        var remoteJoin = new byte[] { 1 };
        var versionTwoFence = new byte[versionOneFence.Length + sizeof(uint) + remoteJoin.Length];
        versionOneFence.CopyTo(versionTwoFence, 0);
        versionTwoFence[4] = 2;
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(
            versionTwoFence.AsSpan(versionOneFence.Length, sizeof(uint)),
            checked((uint)remoteJoin.Length)
        );
        remoteJoin.CopyTo(versionTwoFence.AsSpan(versionOneFence.Length + sizeof(uint)));
        var encoded = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            recovery with
            {
                MembershipMutation = versionTwoFence,
                OperationRecovery = ReadOnlyMemory<byte>.Empty,
            }
        );
        encoded[4] = 1;
        Array.Resize(ref encoded, encoded.Length - sizeof(uint) - sizeof(byte));

        var restored = ZLinkCanonicalParticipantRecoveryCodec.Decode(encoded);
        Assert.True(restored.OperationRecovery.IsEmpty);
        Assert.Equal(versionTwoFence, restored.MembershipMutation.ToArray());
        Assert.Throws<InvalidDataException>(() =>
            ZLinkActorRelocationSourceFenceCodec.Decode(restored.MembershipMutation.Span)
        );
    }

    [Fact]
    public void Canonical_participant_recovery_rejects_unknown_policy()
    {
        var encoded = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            CreateCanonicalParticipantRecovery(ZLinkObjectMaintenancePolicyKind.Snapshot)
        );
        encoded[^1] = byte.MaxValue;

        Assert.Throws<InvalidDataException>(() =>
            ZLinkCanonicalParticipantRecoveryCodec.Decode(encoded)
        );
    }

    private static ZLinkCanonicalParticipantRecovery CreateCanonicalParticipantRecovery(
        ZLinkObjectMaintenancePolicyKind maintenancePolicy
    ) =>
        new(
            new ZLinkAuthorityKey("actor:actor-1"),
            ZLinkPlacementObjectKind.Actor,
            7,
            3,
            "v1",
            "player",
            ReadOnlyMemory<byte>.Empty,
            ReadOnlyMemory<byte>.Empty,
            ReadOnlyMemory<byte>.Empty,
            maintenancePolicy
        );

    [Fact]
    public void Remote_join_recovery_preserves_independent_one_megabyte_messages()
    {
        const int maximumMessageBytes = 1024 * 1024;
        var requestPayload = Enumerable.Repeat((byte)0x5a, maximumMessageBytes).ToArray();
        var replyPayload = Enumerable.Repeat((byte)0xa5, maximumMessageBytes).ToArray();
        var recovery = CreateRecovery(requestPayload, replyPayload);
        var remoteJoinRecovery = ActorRemoteJoinRecoveryCodecBoundaryTests.EncodeSavedWork(
            recovery
        );
        Assert.True(remoteJoinRecovery.Length > 2 * maximumMessageBytes);

        var sourceRid = RoutingId.From("source-node");
        var participantRecovery = ZLinkCanonicalParticipantRecoveryCodec.Encode(
            new ZLinkCanonicalParticipantRecovery(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor-1"),
                ZLinkPlacementObjectKind.Actor,
                7,
                3,
                "v1",
                "player",
                ReadOnlyMemory<byte>.Empty,
                ZLinkActorRelocationSourceFenceCodec.Encode(
                    new ZLinkActorRelocationSourceFence("source-owner", 3, sourceRid, 7)
                ),
                remoteJoinRecovery
            )
        );
        var inventory = new ZLinkRelocationEnvelope(
            Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            1,
            new byte[32],
            [
                new ZLinkRelocationParticipantEnvelope(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey("actor-1"),
                    ZLinkPlacementObjectKind.Actor,
                    7,
                    3,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    [],
                    participantRecovery
                )
                {
                    CanonicalParticipantId = 1,
                },
            ]
        );
        var canonical = ZLinkCanonicalActorRelocationWriter.CreateInitial(inventory, 0);
        var restored = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(canonical);
        var restoredParticipant = Assert.Single(restored.Participants);
        Assert.True(
            ZLinkActorRemoteJoinRecoverySavedWork.TryReadUnique(
                restoredParticipant,
                out _,
                out var restoredRecovery
            )
        );

        Assert.Equal(requestPayload, restoredRecovery.Request.Request);
        Assert.Equal(replyPayload, restoredRecovery.Reply);

        var job = Assert.Single(restoredParticipant.AcceptedJobs);
        var duplicate = inventory with
        {
            Participants = [inventory.Participants[0] with { AcceptedJobs = [job, job] }],
        };
        var failure = Assert.Throws<ArgumentException>(() =>
            ZLinkCanonicalActorRelocationWriter.CreateInitial(duplicate, 0)
        );
        Assert.Contains("Accepted job sequences must be strictly increasing", failure.Message);
    }

    [Fact]
    public void Remote_join_uses_the_authoritative_current_spot_id()
    {
        const string entrySpotId = "actor-a-entry-01234567-89ab-4cde-8fab-0123456789ab";
        var authority = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "player",
            "actor-1",
            entrySpotId,
            7,
            ZLinkSpotKind.Entry,
            "owner-1",
            3,
            "mesh",
            RoutingId.From("actor-a"),
            7
        );

        var sourceSpotId = ZLinkActorRemoteJoiner.ResolveSourceSpotId(authority);

        Assert.Equal(entrySpotId, sourceSpotId);
    }

    [Fact]
    public async Task Relocation_admission_commit_and_target_continuation_keep_one_root_flow()
    {
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        var codecs = new ZLinkCodecRegistryBuilder();
        IReadOnlyList<Message> admissionParts;
        IReadOnlyList<Message> commitParts;
        using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
        {
            admissionParts = ZLinkRemoteActorJoinPackets.EncodeAdmissionRequest(
                ZLinkClientCallCodec.CreateEnvelope(
                    TimeProvider.System,
                    ZLinkMessageKind.Request,
                    "actor-route",
                    ZLinkRemoteActorJoinPackets.AdmissionPacketName,
                    TimeSpan.FromSeconds(1)
                ),
                "actor-1",
                "player",
                "handoff-1",
                DateTimeOffset.UtcNow.AddSeconds(1),
                "source-spot",
                RoutingId.From("source-node"),
                ZLinkMessage.From("admission"),
                codecs,
                actorGeneration: 1,
                actorAuthorityOwnerGeneration: 1,
                predictedPayloadBytes: 1024,
                targetSpotGeneration: 1,
                targetSpotAuthorityOwnerGeneration: 1
            );
            commitParts = ZLinkRemoteActorJoinPackets.EncodeJoinRequest(
                ZLinkClientCallCodec.CreateEnvelope(
                    TimeProvider.System,
                    ZLinkMessageKind.Request,
                    "actor-route",
                    ZLinkRemoteActorJoinPackets.CommitPacketName,
                    TimeSpan.FromSeconds(1)
                ),
                "actor-1",
                "player",
                "handoff-1",
                "source-spot",
                RoutingId.From("source-node"),
                1,
                1,
                null,
                default,
                ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
                Reference(),
                ZLinkMessage.From("join"),
                codecs
            );
        }

        Assert.Null(ZLinkFlowContext.Current);
        ZLinkEnvelopeHeader? targetContinuation = null;
        var targetIngress = new List<(string Packet, ZLinkFlowValue Flow)>();
        // Root-flow preservation across relocation control hops is a tracing
        // behavior; spec 27 §4 forbids flow capture and outbound flow fields
        // at Off and without a provider, so this contract is exercised with a
        // provider and tracing enabled.
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        using var loggerFactory = LoggerFactory.Create(builder =>
            builder.AddProvider(NullLoggerProvider.Instance)
        );
        var dispatcher = new ZLinkSpotRouteDispatcher(
            "actor-route",
            "target-spot",
            new ZLinkSpotPacketRegistry(),
            static () =>
                throw new InvalidOperationException(
                    "Only internal relocation packets are expected."
                ),
            codecs,
            new ZLinkDispatchErrorReporter(options, loggerFactory.CreateLogger("test")),
            (_, header, _) =>
            {
                var current = Assert.IsType<ZLinkFlowValue>(ZLinkFlowContext.Current);
                targetIngress.Add((header.MessageName, current));
                if (header.MessageName == ZLinkRemoteActorJoinPackets.CommitPacketName)
                {
                    using var encoded = ZLinkEnvelopeCodec.EncodeHeader(
                        ZLinkClientCallCodec.CreateEnvelope(
                            TimeProvider.System,
                            ZLinkMessageKind.Command,
                            "actor-route",
                            "target-continuation"
                        )
                    );
                    targetContinuation = ZLinkEnvelopeCodec.DecodeHeader(encoded);
                }
                return ValueTask.FromResult(true);
            }
        );

        try
        {
            await dispatcher.DispatchAsync(
                CreateRoutedReceived(admissionParts),
                CancellationToken.None
            );
            await dispatcher.DispatchAsync(
                CreateRoutedReceived(commitParts),
                CancellationToken.None
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(admissionParts);
            ZLinkMessageParts.DisposeAll(commitParts);
        }

        Assert.Equal(
            [
                ZLinkRemoteActorJoinPackets.AdmissionPacketName,
                ZLinkRemoteActorJoinPackets.CommitPacketName,
            ],
            targetIngress.Select(entry => entry.Packet)
        );
        Assert.All(
            targetIngress,
            entry =>
            {
                Assert.Equal(flowId, entry.Flow.FlowId);
                Assert.Equal(ZLinkFlowOrigin.Application, entry.Flow.Origin);
            }
        );
        Assert.Equal(flowId, targetContinuation?.FlowId);
        Assert.Equal(ZLinkFlowOrigin.Application, targetContinuation?.FlowOrigin);
        Assert.Null(ZLinkFlowContext.Current);
    }

    [Fact]
    public void RemoteJoinPacket_Carries_RelocationReference_Separately_From_JoinRequest()
    {
        var codecs = new ZLinkCodecRegistryBuilder();
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "router",
            ZLinkRemoteActorJoinPackets.RequestPacketName,
            TimeSpan.FromSeconds(5)
        );

        var parts = ZLinkRemoteActorJoinPackets.EncodeJoinRequest(
            header,
            "actor-1",
            "player",
            "handoff-1",
            "source-spot",
            RoutingId.From("source-node"),
            1,
            1,
            RoutingId.From("source-node"),
            RoutingId.From("session-1"),
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            Reference(),
            ZLinkMessage.From("join-request"),
            codecs,
            actorNodeGeneration: 11,
            expectedOwnerLeaseGeneration: 5,
            targetAttemptGeneration: 19
        );

        var decoded = ZLinkRemoteActorJoinPackets.DecodeJoinRequest(parts);

        Assert.Equal(
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            decoded.RelocationContentType
        );
        Assert.Equal("root-1", decoded.RelocationReference);
        Assert.Equal((uint)17, decoded.RelocationChecksumCrc32c);
        Assert.Equal(32, decoded.RelocationInventoryDigest.Length);
        Assert.Equal((ulong)11, decoded.ActorNodeGeneration);
        Assert.Equal((ulong)19, decoded.TargetAttemptGeneration);
        Assert.Equal((ulong)5, decoded.ExpectedOwnerLeaseGeneration);
        Assert.Equal(
            "join-request",
            ZLinkRemoteActorJoinPackets.DecodeJoinRequestPayload(decoded, codecs).Decode<string>()
        );
    }

    [Fact]
    public async Task Routed_join_resolves_matching_authority_stable_type()
    {
        var stableType = await ZLinkFrameworkRuntime.ResolveRoutedActorJoinStableTypeAsync(
            JoinRequest(),
            new JoinAuthorityStore(Authority()),
            type => type == "store-player"
        );

        Assert.Equal("store-player", stableType);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Canonical_actor_join_record_decodes_and_reuses_store_admission(
        bool withPayload
    )
    {
        var request = new ActorJoinRequest(
            42,
            new ActorRef("actor-1", 7, "mesh", RoutingId.From("source-node")),
            11,
            3,
            5,
            false,
            "target-spot",
            9,
            RoutingId.From("target-node"),
            12,
            4,
            6
        );
        ZLinkApplicationPayloadEnvelope? application = withPayload
            ? new("JoinRequest", "application/json", new byte[] { 1, 2, 3 })
            : null;
        var head = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(request, application);
        Message[] parts =
        [
            ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                head,
                application is { } payload ? payload.Payload.Span : default
            ),
        ];
        try
        {
            var canonical = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(parts, "mesh");

            Assert.NotNull(canonical);
            Assert.Equal((ulong)42, canonical!.Request.Request.Correlation);
            Assert.Equal("actor-1", canonical.Request.Request.Actor.ActorId);
            Assert.Equal(withPayload, canonical.Payload is not null);
            if (withPayload)
                Assert.Equal(new byte[] { 1, 2, 3 }, canonical.Payload!.Value.Payload.ToArray());

            var stableType = await ZLinkFrameworkRuntime.ResolveCanonicalActorJoinStableTypeAsync(
                canonical.Request.Request,
                new JoinAuthorityStore(Authority()),
                type => type == "store-player"
            );
            Assert.Equal("store-player", stableType);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void Malformed_canonical_actor_join_head_is_rejected()
    {
        using var malformed = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            new byte[] { 0xe2, 0x01, 0x02, 0x08 }
        );

        Assert.Null(ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin([malformed], "mesh"));
    }

    [Theory]
    [InlineData("missing", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("fence", ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData("no-factory", ZLinkFrameworkErrorKind.Rejected)]
    public async Task Canonical_actor_join_store_admission_preserves_typed_terminals(
        string scenario,
        ZLinkFrameworkErrorKind expected
    )
    {
        var store = scenario switch
        {
            "missing" => new JoinAuthorityStore(),
            "fence" => new JoinAuthorityStore(
                Authority() with
                {
                    Allocation = Authority().Allocation with { DescriptorLifecycleGeneration = 12 },
                }
            ),
            _ => new JoinAuthorityStore(Authority()),
        };
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime
                .ResolveCanonicalActorJoinStableTypeAsync(
                    CanonicalJoinRequest(),
                    store,
                    _ => scenario != "no-factory"
                )
                .AsTask()
        );

        Assert.Equal(expected, failure.Kind);
    }

    [Theory]
    [InlineData("no-store", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("missing", ZLinkFrameworkErrorKind.NotFound)]
    [InlineData("unreadable", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("fence", ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData("forged-type", ZLinkFrameworkErrorKind.TypeMismatch)]
    [InlineData("no-factory", ZLinkFrameworkErrorKind.Rejected)]
    public async Task Routed_join_authority_resolution_reports_typed_terminal(
        string scenario,
        ZLinkFrameworkErrorKind expected
    )
    {
        var request =
            scenario == "forged-type" ? JoinRequest(actorType: "forged-player") : JoinRequest();
        IZLinkLocationRepository? store = scenario switch
        {
            "no-store" => null,
            "missing" => new JoinAuthorityStore(),
            "unreadable" => new JoinAuthorityStore(throwOnRead: true),
            "fence" => new JoinAuthorityStore(
                Authority() with
                {
                    Allocation = Authority().Allocation with { DescriptorLifecycleGeneration = 12 },
                }
            ),
            _ => new JoinAuthorityStore(Authority()),
        };

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            ZLinkFrameworkRuntime
                .ResolveRoutedActorJoinStableTypeAsync(
                    request,
                    store,
                    _ => scenario != "no-factory"
                )
                .AsTask()
        );

        Assert.Equal(expected, failure.Kind);
    }

    private static ZLinkRemoteActorJoinRequest JoinRequest(string actorType = "store-player") =>
        new(
            "actor-1",
            actorType,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            null,
            null,
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            "root-1",
            17,
            Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            1,
            new byte[32],
            ZLinkEnvelopeCodec.DefaultContentType,
            [1],
            [],
            "source-spot",
            RoutingId.From("source-node").ToBytes().ToArray(),
            7,
            3,
            ActorNodeGeneration: 11,
            ExpectedOwnerLeaseGeneration: 5
        );

    private static ActorJoinRequest CanonicalJoinRequest() =>
        new(
            42,
            new ActorRef("actor-1", 7, "mesh", RoutingId.From("source-node")),
            11,
            3,
            5,
            false,
            "target-spot",
            9,
            RoutingId.From("target-node"),
            12,
            4,
            6
        );

    private static ZLinkAuthoritySnapshot Authority() =>
        new(
            "v1",
            ReadOnlyMemory<byte>.Empty,
            7,
            3,
            "source-owner",
            5,
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                ZLinkPlacementObjectKind.Actor,
                "store-player",
                new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("source-node")),
                11,
                new ZLinkCapacityVector(1, 0, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );

    private sealed class JoinAuthorityStore(
        ZLinkAuthoritySnapshot? snapshot = null,
        bool throwOnRead = false
    ) : Zlink.Framework.UnitTests.ZLinkLocationStoreTestDouble
    {
        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) =>
            throwOnRead
                ? ValueTask.FromException<ZLinkAuthorityReadResult>(
                    new InvalidOperationException("store unavailable")
                )
                : ValueTask.FromResult<ZLinkAuthorityReadResult>(
                    snapshot is { } found
                        ? new ZLinkAuthorityReadResult.Found(found)
                        : new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)
                );
    }

    private static ZLinkRelocationManifestReference Reference() =>
        new("root-1", 17, Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"), 1, new byte[32]);

    private static ZLinkActorRelocationRecoveryRecord CreateRecovery(
        byte[] requestPayload,
        byte[] replyPayload
    )
    {
        var aggregateId = Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee");
        var targetRid = RoutingId.From("target-node").ToBytes().ToArray();
        return new ZLinkActorRelocationRecoveryRecord(
            new ZLinkRemoteActorJoinRequest(
                "actor-1",
                "player",
                aggregateId.ToString("N"),
                null,
                null,
                ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
                "root-1",
                17,
                aggregateId,
                1,
                new byte[32],
                ZLinkEnvelopeCodec.DefaultContentType,
                requestPayload,
                [],
                "source-spot",
                RoutingId.From("source-node").ToBytes().ToArray(),
                7,
                3,
                ReservationToken: "reservation-1",
                ReservedPayloadBytes: requestPayload.Length,
                TargetNodeRid: targetRid,
                TargetNodeGeneration: 11,
                TargetSpotGeneration: 5,
                TargetAuthorityOwnerGeneration: 4,
                TargetSpotAuthorityOwnerGeneration: 2,
                RelocationCoordinatorOwnerId: "source-owner",
                RelocationCoordinatorLeaseGeneration: 3,
                RelocationCoordinatorNodeRid: RoutingId.From("source-node").ToBytes().ToArray(),
                RelocationCoordinatorNodeGeneration: 7,
                RelocationCoordinatorExpectedAuthorityStoreVersion: "v1",
                ActorNodeGeneration: 7,
                ExpectedOwnerLeaseGeneration: 3
            ),
            "target-spot",
            targetRid,
            11,
            5,
            4,
            19,
            41,
            ZLinkEnvelopeCodec.DefaultContentType,
            replyPayload,
            CompletionRequested: true
        );
    }

    [Fact]
    public void Actor_relocation_root_rejects_a_substituted_target_node_fence()
    {
        var aggregateId = Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee");
        var request = new ZLinkRemoteActorJoinRequest(
            "actor-1",
            "player",
            aggregateId.ToString("N"),
            RoutingId.From("session-node").ToBytes().ToArray(),
            RoutingId.From("session").ToBytes().ToArray(),
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
            0,
            aggregateId,
            3,
            new byte[32],
            ZLinkEnvelopeCodec.DefaultContentType,
            [1],
            [],
            "source-spot",
            RoutingId.From("source-node").ToBytes().ToArray(),
            7,
            3,
            ReservationToken: "reservation-1",
            ReservedPayloadBytes: 1024,
            TargetNodeRid: RoutingId.From("target-node").ToBytes().ToArray(),
            TargetNodeGeneration: 11,
            TargetSpotGeneration: 5,
            TargetAuthorityOwnerGeneration: 4,
            TargetSpotAuthorityOwnerGeneration: 2,
            RelocationCoordinatorOwnerId: "source-owner",
            RelocationCoordinatorLeaseGeneration: 3,
            RelocationCoordinatorNodeRid: RoutingId.From("source-node").ToBytes().ToArray(),
            RelocationCoordinatorNodeGeneration: 7,
            RelocationCoordinatorExpectedAuthorityStoreVersion: "v1",
            ActorNodeGeneration: 7,
            ExpectedOwnerLeaseGeneration: 3
        );
        var recovery = new ZLinkActorRelocationRecoveryRecord(
            request,
            "target-spot",
            RoutingId.From("target-node").ToBytes().ToArray(),
            11,
            5,
            4,
            1,
            0,
            null,
            [],
            CompletionRequested: false
        );
        var sourceRid = RoutingId.From("source-node");
        var source = new ZLinkAuthoritySnapshot(
            "v1",
            ReadOnlyMemory<byte>.Empty,
            7,
            3,
            "source-owner",
            3,
            new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Active,
                ZLinkPlacementObjectKind.Actor,
                "player",
                new ZLinkMeshNodeDescriptorKey("mesh", sourceRid),
                7,
                new ZLinkCapacityVector(1, 0, null)
            ),
            null,
            DateTimeOffset.UtcNow
        );
        var sourceAuthority = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "player",
            "actor-1",
            "source-spot",
            7,
            ZLinkSpotKind.Entry,
            "source-owner",
            3,
            "mesh",
            sourceRid,
            7
        );
        var destination = new ZLinkStandaloneActorRelocationDestination(
            "target-spot",
            5,
            ZLinkSpotKind.Entry,
            RoutingId.From("target-node"),
            11,
            "mesh",
            new ZLinkLocationOwnerToken("target-owner", 4)
        );
        var envelope = ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
            source,
            sourceAuthority,
            destination,
            aggregateId,
            new byte[] { 2 },
            [],
            default,
            recovery
        );
        var initialEnvelope = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(
            ZLinkCanonicalActorRelocationWriter.CreateInitial(envelope, applicationVersion: 1)
        );
        var matchingWire = request with
        {
            RelocationAggregateGeneration = initialEnvelope.AggregateGeneration,
            RelocationInventoryDigest = initialEnvelope.InventoryDigest.ToArray(),
        };
        var loaded = ZLinkActorRelocationRoot.Load(matchingWire, initialEnvelope);
        Assert.Equal("actor-1", loaded.Recovery.Request.ActorId);

        var wire = matchingWire with
        {
            TargetNodeRid = RoutingId.From("other-target-node").ToBytes().ToArray(),
        };

        var error = Assert.Throws<ZLinkFrameworkException>(() =>
        {
            _ = ZLinkActorRelocationRoot.Load(wire, initialEnvelope);
        });

        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
        Assert.False(error.RetryAdvice != ZLinkRetryAdvice.DoNotRetry);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Handoff_completion_envelope_preserves_the_current_flow(bool deferred)
    {
        using var flow = ZLinkFlowContext.Enter(null, null, true, ZLinkFlowOrigin.Lifecycle);
        var expected = Assert.IsType<ZLinkFlowValue>(ZLinkFlowContext.Current);
        var header = ZLinkClientCallCodec.CreateEnvelope(
            TimeProvider.System,
            ZLinkMessageKind.Request,
            "router",
            ZLinkRemoteActorJoinPackets.HandoffCompletionPacketName,
            TimeSpan.FromSeconds(5)
        );
        var parts = ZLinkRemoteActorJoinPackets.EncodeHandoffCompletionRequest(
            header,
            "actor-1",
            "handoff-1",
            "source-spot",
            RoutingId.From("source-node"),
            "target-spot",
            deferred ? new ZLinkActorJoinOperationId(11, 29) : null,
            new ZLinkRemoteActorAdmissionReply(
                true,
                ZLinkEnvelopeCodec.DefaultContentType,
                [1, 2, 3],
                0
            ),
            null,
            []
        );
        try
        {
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(parts);
            Assert.Equal(expected.FlowId, decoded.FlowId);
            Assert.Equal(expected.Origin, decoded.FlowOrigin);
            var completion = ZLinkRemoteActorJoinPackets.DecodeHandoffCompletionRequest(parts);
            Assert.True((completion.OperationIdHigh | completion.OperationIdLow) != 0);
            Assert.Equal(deferred, completion.CompletionRequested);
            if (deferred)
            {
                Assert.Equal((ulong)11, completion.OperationIdHigh);
                Assert.Equal((ulong)29, completion.OperationIdLow);
                Assert.Equal([1, 2, 3], completion.Reply);
            }
            else
            {
                Assert.Null(completion.ReplyContentType);
                Assert.Null(completion.Reply);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void Admission_reply_round_trips_the_advertised_receive_chunk_limit()
    {
        var reply = new ZLinkRemoteActorAdmissionReply(
            true,
            ZLinkEnvelopeCodec.DefaultContentType,
            [],
            0,
            "token",
            0,
            RoutingId.From("target-node").ToBytes().ToArray(),
            1,
            2,
            3,
            4,
            ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes
        );
        var parts = ZLinkSpotReplyEnvelope.EncodeResponseParts(
            "router",
            ZLinkRemoteActorJoinPackets.AdmissionPacketName,
            "correlation-1",
            reply,
            typeof(ZLinkRemoteActorAdmissionReply)
        );
        try
        {
            var decoded = ZLinkRemoteActorJoinPackets.DecodeAdmissionReplyAndDispose(
                new ZLinkBackendRouteReceived(parts, null, null, null, null),
                "actor-1",
                "target-spot"
            );
            Assert.Equal(
                ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes,
                decoded.ReceiveChunkLimitBytes
            );
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void Admission_reply_missing_the_receive_chunk_limit_field_decodes_as_not_advertised()
    {
        //  Legacy wire shape (no ReceiveChunkLimitBytes property at all —
        //  as an older peer without this field would emit) must decode
        //  tolerantly to "not advertised" rather than fail.
        var reply = new ZLinkRemoteActorAdmissionReply(
            true,
            ZLinkEnvelopeCodec.DefaultContentType,
            [],
            0,
            "token",
            0,
            RoutingId.From("target-node").ToBytes().ToArray(),
            1,
            2,
            3,
            4
        );
        var parts = ZLinkSpotReplyEnvelope.EncodeResponseParts(
            "router",
            ZLinkRemoteActorJoinPackets.AdmissionPacketName,
            "correlation-2",
            reply,
            typeof(ZLinkRemoteActorAdmissionReply)
        );
        try
        {
            var decoded = ZLinkRemoteActorJoinPackets.DecodeAdmissionReplyAndDispose(
                new ZLinkBackendRouteReceived(parts, null, null, null, null),
                "actor-1",
                "target-spot"
            );
            Assert.Equal(0UL, decoded.ReceiveChunkLimitBytes);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Theory]
    [InlineData(256 * 1024, 0UL, 256 * 1024L)]
    [InlineData(256 * 1024, 32_768UL, 32_768L)]
    [InlineData(16_384, 32_768UL, 16_384L)]
    public void Effective_direct_transfer_chunk_limit_takes_the_minimum(
        long configuredChunkLimit,
        ulong advertisedReceiveChunkLimitBytes,
        long expected
    )
    {
        Assert.Equal(
            expected,
            ZLinkRemoteActorJoinPackets.EffectiveDirectTransferChunkLimit(
                configuredChunkLimit,
                advertisedReceiveChunkLimitBytes
            )
        );
    }

    // The Framework route dispatcher receives a framework-owned record. It owns a
    // private copy of the parts and disposes that copy, so the caller's originals
    // remain valid.
    private static ZLinkBackendRouteReceived CreateRoutedReceived(IReadOnlyList<Message> parts)
    {
        var owned = parts.Select(static part => Message.From(part.AsReadOnlySpan())).ToArray();
        return new ZLinkBackendRouteReceived(
            owned,
            sourceNodeRid: RoutingId.From("transfer-source"),
            spotId: "transfer-target",
            requestSeq: null,
            reply: null
        );
    }

    [Fact]
    public void Unbound_source_join_request_carries_a_non_empty_relocation_coordinator_fence()
    {
        //  Regression for the unbound-source ZLJR blocker: the target's ZLJR
        //  decoder requires a durable coordinator fence (owner/lease/node/
        //  store-version) whether or not a session happens to be bound. An
        //  unbound source must still populate it from the source authority.
        var relocationId = Guid.Parse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee");
        var sourceNodeRid = RoutingId.From("source-node");
        var sessionRelocationContext = ZLinkSessionRelocationContext.Create(
            relocationId,
            "source-owner",
            3,
            sourceNodeRid,
            7,
            "v1"
        );

        var request = ZLinkRemoteActorJoinPackets.CreateJoinRequest(
            "actor-1",
            "player",
            relocationId.ToString("N"),
            "source-spot",
            sourceNodeRid,
            actorGeneration: 7,
            actorAuthorityOwnerGeneration: 3,
            boundSessionNodeRid: null,
            boundSessionRid: default,
            ZLinkRemoteActorJoinPackets.SnapshotRelocationContentType,
            Reference(),
            ZLinkMessage.From("unbound-payload"),
            new ZLinkCodecRegistryBuilder(),
            boundSessionIdentity: null,
            reservation: null,
            sessionRelocationContext: sessionRelocationContext
        );

        Assert.Null(request.BoundSessionNodeRid);
        Assert.Null(request.BoundSessionRid);
        Assert.False(string.IsNullOrEmpty(request.RelocationCoordinatorOwnerId));
        Assert.NotEqual(0UL, request.RelocationCoordinatorLeaseGeneration);
        Assert.NotNull(request.RelocationCoordinatorNodeRid);
        Assert.NotEqual(0UL, request.RelocationCoordinatorNodeGeneration);
        Assert.False(
            string.IsNullOrEmpty(request.RelocationCoordinatorExpectedAuthorityStoreVersion)
        );
    }
}
