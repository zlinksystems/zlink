// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

public sealed class MeshChannelOwnerLeaseCandidateTests
{
    private const string MeshName = "lease-candidates";

    [Fact]
    public void OwnerObservationRevision()
    {
        var owners = new ZLinkPeerOwnerValues();
        var rid = RoutingId.From("owner-revision");
        var row = Descriptor(rid);
        var now = DateTimeOffset.UnixEpoch;
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var found = new ZLinkOwnerLeaseReadResult.Found(
            new ZLinkLocationOwnerToken(row.OwnerId, row.LeaseGeneration),
            now.AddMinutes(1),
            now
        );
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [row]);
        owners.ObserveOwnerLease(row.OwnerId, owners.BeginRead(), found);
        Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 1));
        var leaseRead = owners.BeginRead();
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [row]);
        owners.ObserveOwnerLease(row.OwnerId, leaseRead, new ZLinkOwnerLeaseReadResult.Missing());
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 1));
        Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));

        var pending = owners.BeginRead();
        var next = row with { LeaseGeneration = 2 };
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [next]);
        owners.ObserveOwnerLease(row.OwnerId, pending, found);
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 1));
        owners.ObserveOwnerLease(
            row.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing()
        );
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 1));
    }

    [Fact]
    public void DiscoveryRecoveryClock()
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
    public async Task ChannelSelectionPlan()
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
    public async Task ChannelSelectionClock()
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
    public void PeerOwnerObservations()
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
    public void ChannelDiscoveryScan()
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
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));
    }

    [Fact]
    public void ChannelRecoveryClock()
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
    public void ChannelRecoveryObservation()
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
    public async Task ChannelMembershipLifecycle()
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
            node.PruneMissingOwners();
            Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, generation));
        }
    }

    [Fact]
    public void DescriptorReadIdentity()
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
    public async Task ChannelLeaseObservation()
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
        node.RefreshChannelSelectionPlans();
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

        owners.ForgetStore();
        Assert.Single(node._channelSelection.Candidates("events"));
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        Assert.Empty(node._channelSelection.Candidates("events"));
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        Assert.Single(node._channelSelection.Candidates("events"));
    }

    [Fact]
    public async Task ManualChannelSelection()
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

    [Fact]
    public async Task ChannelSelectionPopulation()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var owners = new ZLinkPeerOwnerValues();
        node.PeerOwnerValues = owners;
        var rows = Enumerable
            .Range(1, 1000)
            .Select(i => Descriptor(RoutingId.From($"peer-{i}")))
            .ToArray();
        foreach (var row in rows)
        {
            node.SetPeerExpectation(row.Rid, row.Endpoint, row.SecurityIdentity, 1);
            node._peersByRid[row.Rid] = new ZLinkMeshPeer(1)
            {
                RoutingId = row.Rid,
                LifecycleGeneration = 1,
                State = MeshPeerState.Admitted,
                Admitted = true,
                Channels = new Dictionary<string, uint> { ["events"] = 100 },
            };
        }
        var clockReads = 0;
        owners.BindStoreTimeObserver(_ =>
        {
            clockReads++;
            return false;
        });
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), rows);
        var now = DateTimeOffset.UnixEpoch;
        var lease = new ZLinkOwnerLeaseReadResult.Found(
            new ZLinkLocationOwnerToken(rows[0].OwnerId, rows[0].LeaseGeneration),
            now.AddMinutes(1),
            now
        );
        owners.ObserveOwnerLease(rows[0].OwnerId, owners.BeginRead(), lease);
        node.RefreshChannelSelectionPlans();
        Assert.Equal(1000, node._channelSelection.Candidates("events").Count);
        clockReads = 0;
        Assert.True(node._channelSelection.TrySelect("events", out var rid));
        Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 1));
        Assert.InRange(clockReads, 0, 1);
        var changes = 0;
        owners.TargetEligibilityChanged += () => changes++;
        owners.TargetEligibilityChanged += node.RefreshChannelSelectionPlans;
        var plan = node._channelSelection.Candidates("events");
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), rows);
        Assert.Same(plan, node._channelSelection.Candidates("events"));
        owners.ObserveOwnerLease(rows[0].OwnerId, owners.BeginRead(), lease);
        Assert.Equal(0, changes);

        var current = node._peersByRid[rid];
        current.LifecycleGeneration = 2;
        node.SetPeerExpectation(rid, rows[0].Endpoint, rows[0].SecurityIdentity, 2);
        node.DisconnectPeer(rid, 1);
        Assert.Same(current, node._peersByRid[rid]);
        Assert.True(current.Admitted);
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
