// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

public sealed class MeshChannelOwnerLeaseCandidateTests
{
    private const string MeshName = "lease-candidates";

    [Fact]
    public void Store_Health_Identifies_Recovery_Grace_From_Scan_Start()
    {
        var time = new ManualTimeProvider();
        var health = new ZLinkLocationStoreHealth(time);
        var ttl = TimeSpan.FromSeconds(10);
        health.ReportFailure("mesh-node-resolver-read", new IOException("store unavailable"));
        var outageScanStartedAt = time.GetTimestamp();
        Assert.True(health.ShouldDeferMissingDescriptors(outageScanStartedAt, ttl));

        health.ReportSuccess("mesh-node-resolver-read");
        var recoveryScanStartedAt = time.GetTimestamp();
        Assert.True(health.ShouldDeferMissingDescriptors(recoveryScanStartedAt, ttl));

        time.Advance(ttl);
        Assert.False(health.ShouldDeferMissingDescriptors(time.GetTimestamp(), ttl));
    }

    [Fact]
    public async Task RouteMeshSelection_Excludes_Confirmed_Expiry_And_Rebuilds_On_Lease_Refresh()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        node.PeerOwnerValues = owners;

        var peerRid = RoutingId.From("lease-candidate-peer");
        var descriptor = Descriptor(peerRid);
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = peerRid,
            LifecycleGeneration = descriptor.LifecycleGeneration,
            State = MeshPeerState.Admitted,
            Admitted = true,
            Channels = new Dictionary<string, uint>(StringComparer.Ordinal) { ["events"] = 100 },
        };
        node._peersByRid.Add(peerRid, peer);
        node.SetPeerExpectation(peerRid, descriptor.Endpoint, descriptor.SecurityIdentity, 1);

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );

        node.RefreshChannelSelectionPlans();
        Assert.True(node._channelSelection.TrySelect("events", out var selected));
        Assert.Equal(peerRid, selected);
        Assert.Single(node._channelSelection.Candidates("events"));

        now += TimeSpan.FromSeconds(10);
        node.RefreshChannelSelectionPlans();

        Assert.False(node._channelSelection.TrySelect("events", out _));
        Assert.Empty(node._channelSelection.Candidates("events"));

        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        node.RefreshChannelSelectionPlans();

        Assert.True(node._channelSelection.TrySelect("events", out selected));
        Assert.Equal(peerRid, selected);
        Assert.Single(node._channelSelection.Candidates("events"));
    }

    [Fact]
    public async Task RouteMeshSelection_Excludes_Observed_Expiry_Before_The_Next_Store_Scan()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var eligibilityChanges = 0;
        owners.TargetEligibilityChanged += () => eligibilityChanges++;
        node.PeerOwnerValues = owners;

        var peerRid = RoutingId.From("lease-expiry-before-scan-peer");
        var descriptor = Descriptor(peerRid);
        var peer = new ZLinkMeshPeer(1)
        {
            RoutingId = peerRid,
            LifecycleGeneration = descriptor.LifecycleGeneration,
            State = MeshPeerState.Admitted,
            Admitted = true,
            Channels = new Dictionary<string, uint>(StringComparer.Ordinal) { ["events"] = 100 },
        };
        node._peersByRid.Add(peerRid, peer);
        node.SetPeerExpectation(peerRid, descriptor.Endpoint, descriptor.SecurityIdentity, 1);

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        node.RefreshChannelSelectionPlans();
        var changesBeforeExpiry = eligibilityChanges;

        Assert.True(node.TrySelectChannelTarget("events").Selected);
        now += TimeSpan.FromSeconds(10);

        using var payload = Systems.Zlink.Message.From("expired-owner");
        node.Publish(
            "publisher",
            "events",
            "updates",
            [payload],
            Systems.Zlink.SendFlags.None,
            null
        );
        Assert.False(node.TrySelectChannelTarget("events").Selected);
        Assert.Equal(changesBeforeExpiry, eligibilityChanges);
    }

    [Fact]
    public void PeerOwnerValues_Excludes_Only_Confirmed_Invalidity()
    {
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var peerRid = RoutingId.From("lease-observation-peer");
        var descriptor = Descriptor(peerRid);

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing()
        );
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        var replacement = descriptor with
        {
            OwnerId = "replacement-owner",
            LeaseGeneration = 2,
            DescriptorRevision = 2,
        };
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [replacement]);
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        owners.ObserveOwnerLease(
            replacement.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing()
        );
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        owners.ObserveOwnerLease(
            replacement.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(replacement.OwnerId, replacement.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        now += TimeSpan.FromSeconds(10);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
    }

    [Fact]
    public void Healthy_Scan_Omission_Excludes_Target_Even_While_Owner_Lease_Is_Valid()
    {
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var peerRid = RoutingId.From("lease-grace-peer");
        var descriptor = Descriptor(peerRid);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);

        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
    }

    [Fact]
    public void Recovery_Scan_Omission_Defers_Only_Until_Owner_Lease_Expiry()
    {
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var peerRid = RoutingId.From("recovery-lease-grace-peer");
        var descriptor = Descriptor(peerRid);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );

        owners.ObserveDescriptors(
            MeshName,
            owners.BeginRead(),
            [],
            deferMissingUntilRecoveryGrace: true
        );
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        now += TimeSpan.FromSeconds(10);
        owners.ObserveDescriptors(
            MeshName,
            owners.BeginRead(),
            [],
            deferMissingUntilRecoveryGrace: true
        );
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
    }

    [Fact]
    public void Recovery_Scan_Omission_Defers_Unverified_Peer_But_Healthy_Omission_Invalidates_It()
    {
        var owners = new ZLinkPeerOwnerValues();
        var peerRid = RoutingId.From("recovery-unverified-peer");
        var descriptor = Descriptor(peerRid);

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveDescriptors(
            MeshName,
            owners.BeginRead(),
            [],
            deferMissingUntilRecoveryGrace: true
        );
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
    }

    [Fact]
    public async Task Missing_Old_Generation_Is_Retained_While_Admitted_Then_Prunes_After_Peer_Ends()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var owners = new ZLinkPeerOwnerValues();
        node.PeerOwnerValues = owners;
        var peerRid = RoutingId.From("prune-old-generation-peer");
        var descriptor = Descriptor(peerRid);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing()
        );
        node.SetPeerExpectation(
            peerRid,
            descriptor.Endpoint,
            "none",
            descriptor.LifecycleGeneration
        );
        node._peersByRid.Add(
            peerRid,
            new ZLinkMeshPeer(1)
            {
                RoutingId = peerRid,
                LifecycleGeneration = descriptor.LifecycleGeneration,
                State = MeshPeerState.Admitted,
                Admitted = true,
                Channels = new Dictionary<string, uint>(StringComparer.Ordinal)
                {
                    ["events"] = 100,
                },
            }
        );

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        node.RefreshChannelSelectionPlans();
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        Assert.Empty(node._channelSelection.Candidates("events"));

        node.DisconnectPeer(peerRid);
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));

        for (ulong generation = 2; generation < 12; generation++)
        {
            var next = descriptor with
            {
                LifecycleGeneration = generation,
                DescriptorRevision = generation,
            };
            owners.ObserveDescriptors(MeshName, owners.BeginRead(), [next]);
            owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
            node._peersByRid[peerRid] = new ZLinkMeshPeer(1)
            {
                RoutingId = peerRid,
                LifecycleGeneration = generation,
                State = MeshPeerState.Connecting,
                Admitted = false,
            };
            node.RefreshChannelSelectionPlans();
            Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, generation));
        }
    }

    [Fact]
    public void Lease_Observation_With_Descriptor_Read_Identity_Is_Accepted()
    {
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var peerRid = RoutingId.From("same-sequence-peer");
        var descriptor = Descriptor(peerRid);
        var read = owners.BeginRead();

        owners.ObserveDescriptors(MeshName, read, [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            read,
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );

        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));
    }

    [Fact]
    public async Task Lease_Observation_Refreshes_The_Channel_Selection_Plan()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        node.PeerOwnerValues = owners;
        owners.TargetEligibilityChanged += node.RefreshChannelSelectionPlans;

        var peerRid = RoutingId.From("lease-refresh-peer");
        var descriptor = Descriptor(peerRid);
        node._peersByRid.Add(
            peerRid,
            new ZLinkMeshPeer(1)
            {
                RoutingId = peerRid,
                LifecycleGeneration = 1,
                State = MeshPeerState.Admitted,
                Admitted = true,
                Channels = new Dictionary<string, uint>(StringComparer.Ordinal)
                {
                    ["events"] = 100,
                },
            }
        );
        node.SetPeerExpectation(peerRid, descriptor.Endpoint, descriptor.SecurityIdentity, 1);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now + TimeSpan.FromSeconds(10),
                now
            )
        );
        Assert.Single(node._channelSelection.Candidates("events"));

        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing()
        );

        Assert.False(node._channelSelection.TrySelect("events", out _));
        Assert.Empty(node._channelSelection.Candidates("events"));
    }

    [Fact]
    public async Task ManualPeer_RemainsTargetCandidateWithoutLocationOwnerObservation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        node.PeerOwnerValues = new ZLinkPeerOwnerValues();
        var peerRid = RoutingId.From("manual-lease-candidate-peer");
        node._peersByRid.Add(
            peerRid,
            new ZLinkMeshPeer(1)
            {
                RoutingId = peerRid,
                LifecycleGeneration = 1,
                State = MeshPeerState.Admitted,
                Admitted = true,
                Channels = new Dictionary<string, uint>(StringComparer.Ordinal)
                {
                    ["events"] = 100,
                },
            }
        );

        node.RefreshChannelSelectionPlans();

        Assert.True(node._channelSelection.TrySelect("events", out var selected));
        Assert.Equal(peerRid, selected);
        Assert.Single(node._channelSelection.Candidates("events"));
    }

    private static ZLinkMeshNodeDescriptor Descriptor(RoutingId rid) =>
        new(
            MeshName,
            rid,
            LifecycleGeneration: 1,
            DescriptorRevision: 1,
            Endpoint: "tcp://peer:1",
            ChannelWeights: new Dictionary<string, int>(StringComparer.Ordinal)
            {
                ["events"] = 100,
            },
            SecurityIdentity: "peer-security",
            OwnerId: "peer-owner",
            LeaseGeneration: 1,
            UpdatedAt: DateTimeOffset.UnixEpoch
        )
        {
            State = ZLinkFrameworkRuntimeState.Serving,
        };
}
