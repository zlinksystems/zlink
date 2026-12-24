using System.Collections.Concurrent;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class RelocationRuntimeTests
{
    [Fact]
    public async Task TargetCutoverRequiresTheExactStagedRelayJournal()
    {
        var stage = CreateTargetStageForHeldJournal();
        var spot = stage.SpotParticipant;
        var relocationId = new ZLinkServiceWireCodec.RelocationWireId(1, 2);
        var coordinator = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
            stage.SourceOwner.OwnerId,
            checked((ulong)stage.SourceOwner.LeaseGeneration),
            stage.SourceNodeRid,
            stage.SourceNodeLifecycleGeneration,
            "v-source"
        );
        var subject = ZLinkSpotRetireTargetRuntime.CreateCanonicalRelocationObject(
            spot.ObjectKind,
            stage.StableType,
            "room",
            spot.ObjectGeneration,
            spot.AuthorityOwnerGeneration
        );
        // protoc --encode=zlink.framework.service.v1.FrozenRecord, pinned schema.
        var frozenRecord = Convert.FromHexString(
            "0a130a110a016e1101000000000000001a016f200132273a250a01631201741a1d0a017012186170706c69636174696f6e2f6f637465742d73747265616d"
        );
        var data = new ZLinkServiceWireCodec.RelocationDataRecord(
            relocationId,
            stage.TargetAttemptGeneration,
            coordinator,
            ZLinkRelocationRole.Source,
            subject,
            new(Pb.FrozenRecord.Parser.ParseFrom(frozenRecord), ReadOnlyMemory<byte>.Empty)
            {
                ReceivedBytes = frozenRecord,
            }
        );
        await stage.AppendCanonicalInboundDataAsync(data);
        var cutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            relocationId,
            stage.TargetAttemptGeneration,
            coordinator,
            ZLinkRelocationRole.Source,
            subject,
            1,
            0xd369474fU
        );

        stage.ValidateBoundary(cutover);
        Assert.Throws<InvalidDataException>(() =>
            stage.ValidateBoundary(cutover with { BoundaryRecordCount = 2 })
        );
        Assert.Throws<InvalidDataException>(() =>
            stage.ValidateBoundary(
                cutover with
                {
                    // Independent CRC-32C for packet name "q" in the same frozen record.
                    BoundaryChecksumCrc32c = 0x8d57d5efU,
                }
            )
        );
        var held = Assert.Single(stage.SnapshotHeldRecords()).RequireFrozenRecord();
        Assert.Equal(frozenRecord, held.ReceivedBytes!.Value.ToArray());
        Assert.Empty(held.Payload!.Value.ToArray());
    }

    [Theory]
    [InlineData(StagedAuthorityPublication.Complete)]
    [InlineData(StagedAuthorityPublication.MissingMember)]
    [InlineData(StagedAuthorityPublication.WrongAttempt)]
    [InlineData(StagedAuthorityPublication.UnchangedOwnerGeneration)]
    public async Task ExactReconciliationRequiresEveryStagedAuthority(
        StagedAuthorityPublication publication
    )
    {
        using var stopAfterConfirmation = new CancellationTokenSource();
        var authorityReads = new ConcurrentQueue<ZLinkAuthorityKey>();
        var authority = new RecordingAuthorityStore
        {
            AuthorityReads = authorityReads,
            BeforeRead = _ =>
            {
                if (publication == StagedAuthorityPublication.Complete && authorityReads.Count == 2)
                    stopAfterConfirmation.Cancel();
                return Task.CompletedTask;
            },
        };
        var provider = new ZLinkInMemoryProviderLocationStore();
        var leaseStore = new ZLinkProviderLocationRepository(provider);
        var registration = new ZLinkFrameworkRegistration();
        registration.Locations.StoreInstance = provider;
        registration.SpotNodes["mesh"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "mesh",
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            ObjectRoleSelected = true,
            Router = new ZLinkSpotRouterCapabilityRegistration
            {
                BindEndpoint = "tcp://127.0.0.1:0",
                AcquisitionMode = ZLinkPeerAcquisitionMode.Manual,
            },
        };
        var options = registration.Locations.Options;
        await using var location = new ZLinkLocationRuntime(options, leaseStore);
        Assert.True(await location.RenewOwnerLeaseOnceAsync());
        var resolver = new ZLinkStoreLocationResolvers(
            leaseStore,
            new ZLinkOwnerLeaseTracker(leaseStore, options)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(location, resolver);
        using var services = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifecycle)
            .BuildServiceProvider();
        var runtime = CreateBareRuntime(services);
        await runtime.StartAsync(CancellationToken.None);
        try
        {
            var (stage, candidate) = CreateCanonicalPublishedReconciliationFixture();
            var spot = stage.SpotParticipant;
            var actor = spot with
            {
                AuthorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("staged-member"),
                ObjectKind = ZLinkPlacementObjectKind.Actor,
            };
            var node = runtime.GetSpotNodeRuntime("mesh");
            stage = stage with
            {
                Node = node,
                Envelope = stage.Envelope with { Participants = [spot, actor] },
                TargetNodeLifecycleGeneration = node.Node.MeshStatus().LifecycleGeneration,
                TargetOwnerLeaseGeneration = checked((ulong)lifecycle.OwnerToken.LeaseGeneration),
                TargetAttemptGeneration = 2,
            };
            var descriptor = new ZLinkMeshNodeDescriptorKey("mesh", node.Node.RoutingId);
            var owner = lifecycle.OwnerToken;
            var template = Assert.Single(candidate.Authorities).Snapshot;
            var committed = template with
            {
                OwnerId = owner.OwnerId,
                OwnerLeaseGeneration = owner.LeaseGeneration,
                AuthorityOwnerGeneration = stage.TargetAuthorityOwnerGeneration + 1,
                Allocation = template.Allocation with
                {
                    Descriptor = descriptor,
                    DescriptorLifecycleGeneration = stage.TargetNodeLifecycleGeneration,
                },
                Relocation = template.Relocation! with
                {
                    Target = new(
                        descriptor.Rid.ToHex(),
                        stage.TargetNodeLifecycleGeneration,
                        owner.OwnerId,
                        stage.TargetOwnerLeaseGeneration,
                        stage.TargetAttemptGeneration
                    ),
                },
            };
            authority.Seed(
                spot.AuthorityKey,
                publication == StagedAuthorityPublication.WrongAttempt
                    ? committed with
                    {
                        Relocation = committed.Relocation! with
                        {
                            Target = committed.Relocation.Target! with { AttemptGeneration = 1 },
                        },
                    }
                    : committed
            );
            authority.Seed(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey("outside-stage"),
                committed
            );
            if (publication != StagedAuthorityPublication.MissingMember)
            {
                var member = committed with
                {
                    Allocation = committed.Allocation with { ObjectKind = actor.ObjectKind },
                };
                if (publication == StagedAuthorityPublication.UnchangedOwnerGeneration)
                    member = member with
                    {
                        AuthorityOwnerGeneration = actor.AuthorityOwnerGeneration,
                    };
                authority.Seed(actor.AuthorityKey, member);
            }

            var target = new ZLinkSpotRetireTargetRuntime(
                services,
                runtime,
                new ZLinkFrameworkRegistration { Locations = { _repository = authority } }
            );
            var fence = new ZLinkAggregateFence(
                stage.Envelope.AggregateId,
                stage.Envelope.AggregateGeneration
            );
            Assert.True(target.TryTrackStage(fence, stage));

            Assert.True(
                ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(committed, out var previous)
            );
            Assert.Same(
                stage.Terminal.Task,
                target.FindTargetTerminal(previous.State, actor.AuthorityKey)
            );
            Assert.Null(
                target.FindTargetTerminal(
                    previous.State with
                    {
                        TargetAttemptGeneration = stage.TargetAttemptGeneration + 1,
                    },
                    actor.AuthorityKey
                )
            );

            if (publication == StagedAuthorityPublication.Complete)
            {
                // The live cutover owns its verified root while source completion is absent.
                stage.RememberFinalRoot("published-root", 37);
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    target
                        .PublishInboundAsync(
                            fence,
                            stage.SourceNodeRid,
                            stopAfterConfirmation.Token
                        )
                        .AsTask()
                );
                Assert.Equal(1, Volatile.Read(ref stage.AuthorityPublished));
                Assert.Equal(("published-root", 37U), stage.GetFinalRoot());
                Assert.Equal(
                    committed.AuthorityOwnerGeneration,
                    stage.TargetAuthorityOwnerGeneration
                );
                Assert.Equal(
                    committed.AuthorityOwnerGeneration,
                    stage.TargetAuthorityOwnerGenerationFor(actor)
                );
            }
            else
            {
                Assert.False(
                    await target.PublishInboundAsync(
                        fence,
                        stage.SourceNodeRid,
                        CancellationToken.None
                    )
                );
                Assert.False(stage.HasAuthorityPublication);
                Assert.Equal(0, Volatile.Read(ref stage.AuthorityPublished));
            }
            Assert.Equal(
                publication == StagedAuthorityPublication.WrongAttempt
                    ? new[] { spot.AuthorityKey }
                    : new[] { spot.AuthorityKey, actor.AuthorityKey },
                authorityReads.ToArray()
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    public enum StagedAuthorityPublication
    {
        Complete,
        MissingMember,
        WrongAttempt,
        UnchangedOwnerGeneration,
    }
}
