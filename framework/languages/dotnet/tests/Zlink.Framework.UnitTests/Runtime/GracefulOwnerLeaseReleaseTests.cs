// SPDX-License-Identifier: Elastic-2.0

using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class GracefulOwnerLeaseReleaseTests
{
    private const string MeshName = "graceful-lease-release";
    private static readonly TimeSpan ObserveTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ShutdownTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task GracefulLeaseReleaseExcludesTargetImmediatelyAndKeepsInboundSource()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var owners = new ZLinkPeerOwnerValues();
        var now = DateTimeOffset.UnixEpoch;
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var retained = true;
        owners.BindRouteRetention(MeshName, (_, _) => retained);
        node.PeerOwnerValues = owners;

        var peerRid = RoutingId.From("graceful-peer");
        var descriptor = Descriptor(peerRid, lifecycleGeneration: 1);
        node._peersByRid[peerRid] = new ZLinkMeshPeer(1)
        {
            RoutingId = peerRid,
            LifecycleGeneration = 1,
            State = MeshPeerState.Admitted,
            Admitted = true,
            RouteGeneration = 1,
            Channels = new Dictionary<string, uint>(StringComparer.Ordinal) { ["events"] = 100 },
        };

        var eligibilityChanges = 0;
        owners.TargetEligibilityChanged += () => eligibilityChanges++;
        owners.TargetEligibilityChanged += node.RefreshChannelSelectionPlans;

        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                now.AddSeconds(60),
                now
            )
        );
        node.RefreshChannelSelectionPlans();
        Assert.True(node._channelSelection.TrySelect("events", out var selected));
        Assert.Equal(peerRid, selected);
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));

        eligibilityChanges = 0;
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(10))
        );

        Assert.Equal(1, eligibilityChanges);
        Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, peerRid, 1));
        Assert.False(node._channelSelection.TrySelect("events", out _));
        Assert.Empty(node._channelSelection.Candidates("events"));
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));

        retained = false;
        Assert.Null(owners.TryGetRemembered(MeshName, peerRid, 1));
    }

    [Fact]
    public async Task NonGracefulResolveFastPathSkipsRouteRetentionCheck()
    {
        var rid = RoutingId.From("normal-fast-path");
        var descriptor = Descriptor(rid, lifecycleGeneration: 1);
        var now = DateTimeOffset.UnixEpoch;
        var owners = new ZLinkPeerOwnerValues();
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        var retentionChecks = 0;
        owners.BindRouteRetention(
            MeshName,
            (_, _) =>
            {
                retentionChecks++;
                return false;
            }
        );
        SeedVerified(owners, descriptor, now, now.AddSeconds(60));

        var resolved = await owners.ResolveAsync(
            MeshName,
            rid,
            1,
            (_, _) => throw new InvalidOperationException("Unexpected descriptor read"),
            (_, _) => throw new InvalidOperationException("Unexpected lease read"),
            CancellationToken.None
        );

        Assert.NotNull(resolved);
        Assert.Equal(descriptor.OwnerId, resolved.Value.OwnerId);
        Assert.Equal(0, retentionChecks);
    }

    [Fact]
    public void GracefulLeaseReleaseOrderBothDirections()
    {
        var rid = RoutingId.From("order-peer");
        var descriptor = Descriptor(rid, lifecycleGeneration: 1);
        var now = DateTimeOffset.UnixEpoch;

        // Order A: Missing arrives while route is retained, then ended admission is removed.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            var retained = true;
            owners.BindRouteRetention(MeshName, (_, _) => retained);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(5))
            );
            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 1));
            Assert.True(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 1));

            retained = false;
            owners.PruneMissingDescriptorEntry(MeshName, rid, 1, retainsAdmission: false);
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }

        // Order B: Ended admission is removed first, then Missing arrives later -> never enters grace.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            var retained = true;
            owners.BindRouteRetention(MeshName, (_, _) => retained);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            retained = false;
            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(5))
            );
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));

            // Even if route retention flips back, the discarded value must not revive.
            retained = true;
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }
    }

    [Fact]
    public void NonGracefulPeerReAdmittedSameGenerationDuringStoreOutageKeepsRememberedOwner()
    {
        var rid = RoutingId.From("readmit-same-gen");
        var descriptor = Descriptor(rid, lifecycleGeneration: 7);
        var now = DateTimeOffset.UnixEpoch;

        // Non-graceful peer: removing ended admission while still admitted preserves Verified.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            owners.PruneMissingDescriptorEntry(MeshName, rid, 7, retainsAdmission: true);

            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 7));
            Assert.False(owners.IsTargetOwnerKnownInvalid(MeshName, rid, 7));
        }

        // Graceful-release peer: removing ended admission always discards the graceful-release value.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));
            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(5))
            );
            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 7));

            owners.PruneMissingDescriptorEntry(MeshName, rid, 7, retainsAdmission: true);

            Assert.Null(owners.TryGetRemembered(MeshName, rid, 7));
        }
    }

    [Fact]
    public void GracefulLeaseReleaseDiscardsOnExpiryDifferentTokenStoreReplacementAndLateMissing()
    {
        var rid = RoutingId.From("discard-peer");
        var descriptor = Descriptor(rid, lifecycleGeneration: 1);
        var now = DateTimeOffset.UnixEpoch;

        // 1. Missing with StoreNow >= ExpiresAt does not enter grace.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(60))
            );
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }

        // 2. Observed store time reaching ExpiresAt discards graceful value; late Missing does not revive.
        {
            var owners = new ZLinkPeerOwnerValues();
            var currentNow = now;
            owners.BindStoreTimeObserver(expiry => currentNow >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, currentNow, currentNow.AddSeconds(60));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(currentNow.AddSeconds(10))
            );
            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 1));

            currentNow = now.AddSeconds(60);
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));

            // Late Missing with earlier StoreNow must not revive discarded value.
            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(15))
            );
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }

        // 3. Different owner token clears graceful value.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(10))
            );
            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 1));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Found(
                    new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration + 1),
                    now.AddSeconds(120),
                    now.AddSeconds(11)
                )
            );
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }

        // 4. Store replacement (ForgetStore) discards graceful value and ignores stale-epoch Missing.
        {
            var owners = new ZLinkPeerOwnerValues();
            owners.BindStoreTimeObserver(expiry => now >= expiry);
            owners.BindRouteRetention(MeshName, (_, _) => true);
            SeedVerified(owners, descriptor, now, now.AddSeconds(60));

            var staleRead = owners.BeginRead();
            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                owners.BeginRead(),
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(10))
            );
            Assert.NotNull(owners.TryGetRemembered(MeshName, rid, 1));

            owners.ForgetStore();
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));

            owners.ObserveOwnerLease(
                descriptor.OwnerId,
                staleRead,
                new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(11))
            );
            Assert.Null(owners.TryGetRemembered(MeshName, rid, 1));
        }
    }

    [Fact]
    public async Task ManualConnectionRetainsEndedAdmissionUntilDescriptorWithdrawnAndDiscardsOnNewGenerationAdmission()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var owners = new ZLinkPeerOwnerValues();
        var now = DateTimeOffset.UnixEpoch;
        owners.BindStoreTimeObserver(expiry => now >= expiry);
        owners.BindRouteRetention(MeshName, node.RetainsAdmissionFast);
        node.PeerOwnerValues = owners;

        var peerRid = RoutingId.From("manual-peer");
        var descriptor1 = Descriptor(peerRid, lifecycleGeneration: 1);

        // Admit manual peer (no peer expectation) with lifecycleGeneration 1.
        await using var dealer1 = context.CreateDealerSocket();
        dealer1.SetRoutingId(peerRid);
        var endpoint = $"inproc://graceful-manual-{Guid.NewGuid():N}";
        node.SetRoutingId(RoutingId.From("local-node"));
        node.SetBind(endpoint);
        node.Start();
        await using var pump = new ZLinkMeshDispatchPump(node, new ZLinkMeshCompletionTable());
        pump.EnsureStarted();
        dealer1.Connect(endpoint);
        SendAdmission(dealer1, WireCommand.Hello, lifecycle: 1);
        using (
            await RawMeshPeerAdmission.CompleteAsync(
                dealer1,
                () =>
                {
                    SendAdmission(dealer1, WireCommand.Admit, lifecycle: 1);
                    return Task.CompletedTask;
                }
            )
        ) { }
        await WaitUntilAsync(() => node.RetainsAdmissionFast(peerRid, 1));

        SeedVerified(owners, descriptor1, now, now.AddSeconds(60));
        owners.ObserveOwnerLease(
            descriptor1.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(5))
        );
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));

        // Disconnect manual peer while descriptor is still present in scan.
        dealer1.Close();
        await WaitUntilAsync(() =>
            node.TryClaimIngressSource(peerRid, 0, WireCommand.ChannelSend, out _) == false
            && node.RetainsAdmissionFast(peerRid, 1)
        );

        // Full scan still contains descriptor1 -> PruneMissingOwners + receive turns must keep ended admission & graceful value.
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor1]);
        node.PruneMissingOwners();
        Assert.True(node.RetainsAdmissionFast(peerRid, 1));
        Assert.NotNull(owners.TryGetRemembered(MeshName, peerRid, 1));

        // Withdraw descriptor1 from full scan -> PruneMissingOwners retires ended admission -> empty receive clears it.
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        node.PruneMissingOwners();
        await WaitUntilAsync(() => !node.RetainsAdmissionFast(peerRid, 1));
        Assert.Null(owners.TryGetRemembered(MeshName, peerRid, 1));

        // Now verify same RID re-admitting with lifecycleGeneration 2 immediately discards generation 1.
        await using var dealerGen1 = context.CreateDealerSocket();
        dealerGen1.SetRoutingId(peerRid);
        dealerGen1.Connect(endpoint);
        SendAdmission(dealerGen1, WireCommand.Hello, lifecycle: 1);
        using (
            await RawMeshPeerAdmission.CompleteAsync(
                dealerGen1,
                () =>
                {
                    SendAdmission(dealerGen1, WireCommand.Admit, lifecycle: 1);
                    return Task.CompletedTask;
                }
            )
        ) { }
        await WaitUntilAsync(() => node.RetainsAdmissionFast(peerRid, 1));
        SeedVerified(owners, descriptor1, now, now.AddSeconds(60));
        owners.ObserveOwnerLease(
            descriptor1.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Missing(now.AddSeconds(5))
        );
        dealerGen1.Close();
        await WaitUntilAsync(() => node.RetainsAdmissionFast(peerRid, 1));

        await using var dealerGen2 = context.CreateDealerSocket();
        dealerGen2.SetRoutingId(peerRid);
        dealerGen2.Connect(endpoint);
        SendAdmission(dealerGen2, WireCommand.Hello, lifecycle: 2);
        using (
            await RawMeshPeerAdmission.CompleteAsync(
                dealerGen2,
                () =>
                {
                    SendAdmission(dealerGen2, WireCommand.Admit, lifecycle: 2);
                    return Task.CompletedTask;
                }
            )
        ) { }
        await WaitUntilAsync(() => node.RetainsAdmissionFast(peerRid, 2));
        Assert.False(node.RetainsAdmissionFast(peerRid, 1));
        Assert.Null(owners.TryGetRemembered(MeshName, peerRid, 1));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BufferedActorSendAndRequestExecuteOnceAfterGracefulShutdownAndMissingLease(
        bool autoConnect
    )
    {
        var probe = new Probe();
        var backing = new ZLinkInMemoryLocationStore();
        var locations = new InterceptingLocationStore(backing);
        using var owner = BuildOwnerHost(probe, locations);
        await owner.StartAsync();
        using var gateway = await StartClientHostAsync(owner, backing, autoConnect);
        IHost? blocker = null;
        var releaseBlockerRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            var actorId = "actor-" + Guid.NewGuid().ToString("N");
            var ownerManager = owner.Services.GetRequiredService<IZLinkActorManager>();
            var gatewayActors = gateway.Services.GetRequiredService<IZLinkActorClient>();
            var gatewayFramework = gateway.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var gatewayLocation = gateway.Services.GetRequiredService<ZLinkLocationRuntime>();
            var ownerLocation = owner.Services.GetRequiredService<ZLinkLocationRuntime>();
            var ownerLeases = owner.Services.GetRequiredService<ZLinkOwnerLeaseTracker>();
            var ownerPeerValues = ownerLeases.PeerOwners;

            await ownerManager
                .GetOrCreate(actorId, "actor")
                .InMesh(MeshName)
                .Request(new Ping())
                .Timeout(ObserveTimeout)
                .Async()
                .AsTask()
                .WaitAsync(ObserveTimeout);

            var warmup = await gatewayActors
                .RequestToActor(actorId, new Ping())
                .Timeout(ObserveTimeout)
                .Async<Ack>()
                .AsTask()
                .WaitAsync(ObserveTimeout);
            Assert.NotNull(warmup);

            var gatewayOwnerId = gatewayLocation.OwnerId;
            var ownerId = ownerLocation.OwnerId;

            var blockerReadEntered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );

            locations.HoldLeaseReadExcluding(
                [ownerId, gatewayOwnerId],
                blockerReadEntered,
                releaseBlockerRead.Task
            );

            blocker = await StartClientHostAsync(owner, backing, autoConnect: false);
            var blockerActors = blocker.Services.GetRequiredService<IZLinkActorClient>();

            await blockerReadEntered.Task.WaitAsync(ObserveTimeout);

            var blockerPing = blockerActors
                .RequestToActor(actorId, new Ping())
                .Timeout(ObserveTimeout)
                .Async<Ack>()
                .AsTask();

            await gatewayActors
                .SendToActor(actorId, new Note("before-shutdown"))
                .Async()
                .AsTask()
                .WaitAsync(ObserveTimeout);

            var bufferedRequest = gatewayActors
                .RequestToActor(actorId, new Echo("req-before-shutdown"))
                .Timeout(ObserveTimeout)
                .Async<EchoReply>()
                .AsTask();

            // Perform graceful shutdown on gateway: withdraws descriptor, releases owner lease, closes mesh.
            var shutdownResult = await gatewayFramework
                .ShutdownAsync(ShutdownTimeout)
                .AsTask()
                .WaitAsync(ObserveTimeout);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);

            // Owner reads gateway owner lease after release -> Missing(StoreNow < ExpiresAt).
            var leaseResult = await ownerLeases.ReadOwnerLeaseRawAsync(
                gatewayOwnerId,
                CancellationToken.None
            );
            var missing = Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(leaseResult);
            Assert.NotEqual(DateTimeOffset.MinValue, missing.StoreNow);
            Assert.NotNull(ownerPeerValues);

            // Release blocker so owner drains buffered Note (ActorSend) and Echo (ActorRequest).
            releaseBlockerRead.TrySetResult();
            await blockerPing.WaitAsync(ObserveTimeout);

            // Both buffered ActorSend and ActorRequest must execute exactly once.
            await WaitUntilAsync(() => probe.Notes.Count >= 1 && probe.Requests.Count >= 1);
            Assert.Equal("before-shutdown", Assert.Single(probe.Notes));
            Assert.Equal("req-before-shutdown", Assert.Single(probe.Requests));

            // Buffered request from closed gateway may fail on client side; await quietly.
            try
            {
                await bufferedRequest.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // Expected because gateway already shut down.
            }
        }
        finally
        {
            locations.ClearHold();
            releaseBlockerRead.TrySetResult();
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            if (blocker is not null)
                await blocker.StopAsync(stopCts.Token);
            blocker?.Dispose();
            await gateway.StopAsync(stopCts.Token);
            await owner.StopAsync(stopCts.Token);
        }
    }

    private static void SeedVerified(
        ZLinkPeerOwnerValues owners,
        ZLinkMeshNodeDescriptor descriptor,
        DateTimeOffset now,
        DateTimeOffset expiresAt
    )
    {
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                expiresAt,
                now
            )
        );
    }

    private static void SendAdmission(IDealerSocket dealer, WireCommand command, ulong lifecycle)
    {
        using var head = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                command,
                MeshName,
                "tcp://127.0.0.1:9999",
                lifecycle,
                1,
                new Dictionary<string, uint> { ["events"] = 100 }
            )
        );
        dealer.Send().Message(head).Submit();
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + ObserveTimeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
                throw new TimeoutException("Timed out waiting for condition.");
            await Task.Delay(10);
        }
    }

    private static ZLinkMeshNodeDescriptor Descriptor(RoutingId rid, ulong lifecycleGeneration) =>
        new(
            MeshName,
            rid,
            LifecycleGeneration: lifecycleGeneration,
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

    private static IHost BuildOwnerHost(Probe probe, IZLinkLocationStore locations)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            var objects = mesh.Objects().Server();
            objects.AddEntrySpot<EntrySpot>();
            objects.AddActorFactory<TestActor, TestActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
        });
        return builder.Build();
    }

    private static async Task<IHost> StartClientHostAsync(
        IHost owner,
        IZLinkLocationStore locations,
        bool autoConnect
    )
    {
        var ownerEndpoint = owner
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .GetListenerStatus(ZLinkListenerKind.RouteMesh, MeshName)
            .Endpoint;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(locations);
            var mesh = options.AddRouteMesh(MeshName).Listen("tcp://127.0.0.1:0");
            mesh.Objects().Client();
            if (!autoConnect)
                mesh.PeerConnections.Connect(ownerEndpoint);
        });
        var host = builder.Build();
        await host.StartAsync();
        using var ready = new CancellationTokenSource(ObserveTimeout);
        await foreach (
            var observed in host
                .Services.GetRequiredService<IZLinkRouteMeshRuntime>()
                .ObserveAsync(MeshName, ready.Token)
        )
            if (observed.Status.ReadyPeerCount >= 1)
                break;
        return host;
    }

    private sealed class InterceptingLocationStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private HashSet<string>? _excludeHoldOwners;
        private TaskCompletionSource? _holdEntered;
        private Task? _holdRelease;

        public void ClearHold()
        {
            _excludeHoldOwners = null;
            _holdEntered = null;
            _holdRelease = null;
        }

        public void HoldLeaseReadExcluding(
            IEnumerable<string> excludedOwnerIds,
            TaskCompletionSource entered,
            Task release
        )
        {
            _excludeHoldOwners = new HashSet<string>(excludedOwnerIds, StringComparer.Ordinal);
            _holdEntered = entered;
            _holdRelease = release;
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var keyText = key.ToString();
            if (
                _excludeHoldOwners is { } excluded
                && keyText.Contains("owner", StringComparison.OrdinalIgnoreCase)
                && !excluded.Any(id => keyText.Contains(id, StringComparison.Ordinal))
            )
            {
                _holdEntered?.TrySetResult();
                var release = _holdRelease;
                if (release is not null)
                    await release.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            return await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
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

    public sealed record Ping;

    public sealed record Ack;

    public sealed record Note(string Text);

    public sealed record Echo(string Text);

    public sealed record EchoReply(string Text);

    public sealed class Probe
    {
        public ConcurrentQueue<string> Notes { get; } = new();
        public ConcurrentQueue<string> Requests { get; } = new();
    }

    public sealed class TestActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class TestActorFactory : IZLinkActorFactory<TestActor>
    {
        public ValueTask<TestActor> CreateAsync(IZLinkActorContext context, CancellationToken ct) =>
            ValueTask.FromResult(new TestActor(context));
    }

    public sealed class EntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<TestActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<PingHandler, TestActor>();
            Context.Handlers.AddActorPacket<NoteHandler, TestActor>();
            Context.Handlers.AddActorPacket<EchoHandler, TestActor>();
        }

        public ValueTask OnJoinedActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(TestActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class PingHandler
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, TestActor, Ping, Ack>
    {
        public ValueTask<Ack> HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Ping request,
            CancellationToken ct
        ) => ValueTask.FromResult(new Ack());
    }

    public sealed class NoteHandler(Probe probe)
        : IZLinkEntrySpotActorSendHandler<EntrySpot, TestActor, Note>
    {
        public ValueTask HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Note message,
            CancellationToken ct
        )
        {
            probe.Notes.Enqueue(message.Text);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class EchoHandler(Probe probe)
        : IZLinkEntrySpotActorRequestHandler<EntrySpot, TestActor, Echo, EchoReply>
    {
        public ValueTask<EchoReply> HandleAsync(
            EntrySpot spot,
            TestActor actor,
            IZLinkMessageContext context,
            Echo request,
            CancellationToken ct
        )
        {
            probe.Requests.Enqueue(request.Text);
            return ValueTask.FromResult(new EchoReply(request.Text));
        }
    }
}
