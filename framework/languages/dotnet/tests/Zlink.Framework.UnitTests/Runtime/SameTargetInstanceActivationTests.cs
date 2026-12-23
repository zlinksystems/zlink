using System.Security.Cryptography;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task ReadyInstanceAdmissionSurvivesConcurrentRecoveryDeletion()
    {
        var probe = new ColdSendProbe();
        var blobs = new ObservedActivationRelocationStore();
        HeldRecoveryAuthorityStore? held = null;
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-1575",
            $"recovery-race-{Guid.NewGuid():N}.flow"
        );
        using var flows = new TestHostMessageFlowListener(flowPath);
        Console.WriteLine($"Message flow file: {flowPath}");
        var node = new JoinedActivationNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RecoveryRaceSpot),
            instanceDispatchProbe: probe,
            relocationStore: blobs,
            locationStoreWrapper: inner => held = new(inner)
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var descriptor = Assert.Single(
                await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                row => row.Rid == node.RoutingId
            );
            var target = new ZLinkInstanceSpotActivationTarget(
                store,
                new ZLinkProviderRelocationRepository(blobs),
                runtime.GetSpotNodeRuntime("entry").Catalog,
                node,
                runtime.Registration.SpotNodes["entry"],
                () => new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
            );
            InstanceSpotActivationOperation Operation(ulong id, bool request) =>
                new(
                    new InstanceSpotActivationTarget(
                        "entry",
                        node.RoutingId,
                        descriptor.LifecycleGeneration,
                        HeldRecoveryAuthorityStore.SpotId,
                        "Tests.InstanceSpot",
                        descriptor.DescriptorRevision.ToString(
                            System.Globalization.CultureInfo.InvariantCulture
                        )
                    ),
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    "",
                    new MeshOperationId(1575, id),
                    request,
                    request ? id : 0,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
                );
            IReadOnlyList<ReadOnlyMemory<byte>> Payload(bool request)
            {
                object message = request ? new ProbeRouteMessage("race") : new RecoveryRaceEvent();
                var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                        "entry",
                        ZLinkMessageNameResolver.ResolveFromMessage(message)
                    ),
                    message,
                    runtime.Registration.Codecs
                );
                var result = parts.Select(part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray();
                ZLinkMessageParts.DisposeAll(parts);
                return result;
            }
            var first = target
                .ActivateAsync(Operation(1, false), null, Payload(false), CancellationToken.None)
                .AsTask();
            if (await Task.WhenAny(first, probe.Message.Task) == first)
                await first;
            await probe.Message.Task.WaitAsync(TimeSpan.FromSeconds(5));
            held!.HoldNextRead = true;
            var second = target
                .ActivateAsync(Operation(2, true), null, Payload(true), CancellationToken.None)
                .AsTask();
            await held.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            probe.Release.TrySetResult();
            await blobs.Deleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            held.Release.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await first).Result);
            var terminal = await second.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(RequestResult.Ok, terminal.Result);
            Assert.Equal(
                "race-reply",
                ZLinkClientCallCodec
                    .DecodeEnvelopeReplyAndDispose<ProbeReply>(
                        terminal.ReplyParts.Select(Message.From).ToArray(),
                        "empty",
                        "failed",
                        runtime.Registration.Codecs
                    )
                    .Value
            );
            Assert.Equal(1, probe.HandlerCalls);
        }
        finally
        {
            probe.Release.TrySetResult();
            held!.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class HeldRecoveryAuthorityStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal const string SpotId = "recovery-read-race";
        internal bool HoldNextRead;
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ReadAsync(key, cancellationToken);
            if (
                HoldNextRead
                && key
                    == ZLinkProviderLocationRepository.AuthorityMetaKey(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(SpotId)
                    )
            )
            {
                HoldNextRead = false;
                Entered.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken);
            }
            return result;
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

    private sealed class RecoveryRaceSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<RecoveryRaceEventHandler>();
            Context.Handlers.AddPacket<RecoveryRaceRequestHandler>();
        }
    }

    private sealed record RecoveryRaceEvent;

    private sealed class RecoveryRaceEventHandler(ColdSendProbe probe)
        : IZLinkSpotPacketHandler<RecoveryRaceSpot, RecoveryRaceEvent>
    {
        public async ValueTask HandleAsync(
            RecoveryRaceSpot spot,
            IZLinkMessageContext context,
            RecoveryRaceEvent message,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref probe.HandlerCalls);
            probe.Message.TrySetResult("entered");
            await probe.Release.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class RecoveryRaceRequestHandler
        : IZLinkSpotRequestHandler<RecoveryRaceSpot, ProbeRouteMessage, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            RecoveryRaceSpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ProbeReply(message.Value + "-reply"));
    }

    [Fact]
    public async Task ReadyInstanceIntentDoesNotReadStoreOutsideResolver()
    {
        CountingIntentStore? counter = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new JoinedActivationNode(),
            includeInstanceSpotRoute: true,
            locationStoreWrapper: inner => counter = new CountingIntentStore(inner)
        );
        try
        {
            var address = new InstanceSpotIntentAddress(
                "entry",
                "Tests.InstanceSpot",
                "spot-ready"
            );
            var deadline =
                runtime.Registration.TimeProvider.GetElapsedTime(0)
                + runtime.Registration.DefaultRequestTimeout;
            var beforeReady = counter!.AuthorityReads;
            Assert.NotNull(
                (
                    await runtime.ResolveInstanceSpotAsync(
                        address,
                        CancellationToken.None,
                        deadline
                    )
                ).Handle
            );
            Assert.Equal(beforeReady + 1, counter.AuthorityReads);
            var before = counter.AuthorityReads;
            Assert.NotNull(
                (
                    await runtime.ResolveInstanceSpotAsync(
                        address,
                        CancellationToken.None,
                        deadline
                    )
                ).Handle
            );
            Assert.Equal(before, counter.AuthorityReads);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CountingIntentStore(
        IZLinkLocationStore inner,
        string spotId = "spot-ready"
    ) : IZLinkLocationStore
    {
        public int AuthorityReads { get; private set; }
        public int EndedOwnerReads { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (
                key
                == ZLinkProviderLocationRepository.AuthorityMetaKey(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            )
                AuthorityReads++;
            if (key == ZLinkProviderLocationRepository.OwnerKey("ended-instance-owner"))
                EndedOwnerReads++;
            return inner.ReadAsync(key, cancellationToken);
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

    [Theory]
    [InlineData("disabled")]
    [InlineData("recreate")]
    [InlineData("unregistered")]
    public async Task EndedInstanceIntentReleasesTheRecordUnderEveryPolicy(string policy)
    {
        ReclaimedColdSpot.Initializations = 0;
        var node = new JoinedActivationNode();
        var blobs = new InMemoryRelocationStore();
        var time = new ManualTimeProvider();
        CountingIntentStore? counter = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(ReclaimedColdSpot),
            relocationStore: blobs,
            locationTimeProvider: time,
            joinTimeProvider: time,
            locationStoreWrapper: inner =>
                counter = new CountingIntentStore(inner, "ended-instance"),
            configureNode: registration =>
            {
                if (policy == "recreate")
                    registration.InstanceSpotRelocations["Tests.InstanceSpot"] =
                        registration.InstanceSpotRelocations["Tests.InstanceSpot"] with
                        {
                            PolicyKind = ZLinkObjectRelocationRegistration.RecreatePolicy,
                        };
                if (policy == "unregistered")
                    registration.InstanceSpotRelocations.Remove("Tests.InstanceSpot");
            }
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var descriptor = Assert.Single(
                await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                row => row.Rid == node.RoutingId
            );
            var oldOwner = Assert
                .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                    await store.ClaimOwnerLeaseAsync(
                        "ended-instance-owner",
                        TimeSpan.FromMinutes(2)
                    )
                )
                .Token;
            var oldDescriptor = descriptor with
            {
                Rid = RoutingId.From("old-instance-node"),
                OwnerId = oldOwner.OwnerId,
                LeaseGeneration = oldOwner.LeaseGeneration,
                EntrySpotId = "old-instance-entry",
            };
            if (policy == "unregistered")
                oldDescriptor = oldDescriptor with
                {
                    ObjectCapabilities =
                    [
                        .. oldDescriptor.ObjectCapabilities,
                        new ZLinkObjectCapability(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            "Tests.InstanceSpot",
                            ZLinkObjectMaintenancePolicyKind.Disabled,
                            false,
                            0
                        ),
                    ],
                    Capacity = oldDescriptor.Capacity with
                    {
                        SpotTypes =
                        [
                            .. oldDescriptor.Capacity.SpotTypes,
                            new ZLinkSpotTypeCapacity(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "Tests.InstanceSpot",
                                0,
                                0,
                                0
                            ),
                        ],
                    },
                };
            _ = await store.UpdateMeshNodeAsync(oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
            const string spotId = "ended-instance";
            var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
            var ready = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                new ZLinkInstanceSpotAuthorityPayload(
                    ZLinkInstanceSpotAuthorityState.Ready,
                    spotId,
                    "Tests.InstanceSpot",
                    "entry",
                    oldDescriptor.Rid,
                    oldDescriptor.LifecycleGeneration,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    null
                )
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await store.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.InstanceSpot,
                        key,
                        "Tests.InstanceSpot",
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey("entry", oldDescriptor.Rid),
                        oldDescriptor.LifecycleGeneration,
                        oldOwner,
                        ready,
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                "Tests.InstanceSpot",
                                1
                            )
                        )
                    )
                    {
                        ActivationRecovery = new(
                            "old-intent",
                            SHA256.HashData(ready),
                            ready.Length
                        ),
                    }
                )
            );
            var before = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await store.CommitAsync(reserved.Reservation, ready)
                )
                .Snapshot;
            await store.ReleaseOwnerLeaseAsync(oldOwner);
            // The record names the mesh, and the type as well when the caller did not.
            var address = new InstanceSpotIntentAddress("wrong-mesh", string.Empty, spotId);
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.ResolveSpotHandleAsync(spotId, CancellationToken.None)
            );
            var authorityReads = counter!.AuthorityReads;
            var ownerReads = counter.EndedOwnerReads;
            var resolution = await runtime.ResolveInstanceSpotAsync(
                address,
                CancellationToken.None,
                runtime.Registration.TimeProvider.GetElapsedTime(0)
                    + runtime.Registration.DefaultRequestTimeout
            );
            Assert.Equal(authorityReads + 1, counter.AuthorityReads);
            Assert.Equal(ownerReads + 1, counter.EndedOwnerReads);
            var canonical = resolution.Address;
            Assert.Equal("entry", canonical.MeshName);
            Assert.Equal("Tests.InstanceSpot", canonical.InstanceSpotType);
            Assert.Null(resolution.Handle);
            var named = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.ResolveInstanceSpotAsync(
                    address with
                    {
                        InstanceSpotType = "other-type",
                    },
                    CancellationToken.None,
                    runtime.Registration.TimeProvider.GetElapsedTime(0)
                        + runtime.Registration.DefaultRequestTimeout
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, named.Kind);
            var registration = runtime.Registration.SpotNodes["entry"];
            var target = new ZLinkInstanceSpotActivationTarget(
                store,
                new ZLinkProviderRelocationRepository(blobs),
                runtime.GetSpotNodeRuntime("entry").Catalog,
                node,
                registration,
                () => new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
            );
            InstanceSpotActivationOperation Operation(ulong id) =>
                new(
                    new InstanceSpotActivationTarget(
                        "entry",
                        node.RoutingId,
                        descriptor.LifecycleGeneration,
                        spotId,
                        "Tests.InstanceSpot",
                        descriptor.DescriptorRevision.ToString(
                            System.Globalization.CultureInfo.InvariantCulture
                        )
                    ),
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    "",
                    new MeshOperationId(1575, id),
                    true,
                    id,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
                );
            var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
                ZLinkClientCallCodec.CreateEnvelope(
                    TimeProvider.System,
                    ZLinkMessageKind.Request,
                    "entry",
                    ZLinkMessageNameResolver.ResolveFromMessage(new ProbeRouteMessage("new"))
                ),
                new ProbeRouteMessage("new"),
                runtime.Registration.Codecs
            );
            var payload = parts
                .Select(static part => (ReadOnlyMemory<byte>)part.ToArray())
                .ToArray();
            foreach (var part in parts)
                part.Dispose();
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await target.ActivateAsync(Operation(99), null, payload, CancellationToken.None)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            time.Advance(TimeSpan.FromSeconds(15));
            if (policy != "unregistered")
            {
                var results = await Task.WhenAll(
                    target
                        .ActivateAsync(Operation(1), null, payload, CancellationToken.None)
                        .AsTask(),
                    target
                        .ActivateAsync(Operation(2), null, payload, CancellationToken.None)
                        .AsTask()
                );
                Assert.All(results, terminal => Assert.Equal(RequestResult.Ok, terminal.Result));
                Assert.Equal(1, ReclaimedColdSpot.Initializations);
                var after = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                    .Snapshot;
                Assert.True(after.ObjectGeneration > before.ObjectGeneration);
                var old = Assert.Single(
                    await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                    row => row.Rid == oldDescriptor.Rid
                );
                Assert.Equal(0, old.Capacity.Spots.Active);
            }
            else
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await target.ActivateAsync(Operation(1), null, payload, CancellationToken.None)
                );
                // §6.1: this node cannot take the type, but the record is released all the same.
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
                Assert.Equal(0, ReclaimedColdSpot.Initializations);
                Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                    await store.ReadAuthorityAsync(key)
                );
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ReclaimedColdSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        internal static int Initializations;
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<ReclaimedColdRequestHandler>();

        public ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Initializations++;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReclaimedColdRequestHandler
        : IZLinkSpotRequestHandler<ReclaimedColdSpot, ProbeRouteMessage, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            ReclaimedColdSpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new ProbeReply("new"));
    }

    [Fact]
    public async Task Same_target_cold_event_then_request_joins_activation_in_arrival_order()
    {
        JoinedColdSpot.Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        JoinedColdSpot.Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var node = new JoinedActivationNode();
        var blobs = new InMemoryRelocationStore();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(JoinedColdSpot),
            relocationStore: blobs
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var descriptor = Assert.Single(
                await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                row => row.Rid == node.RoutingId
            );
            var target = new ZLinkInstanceSpotActivationTarget(
                store,
                new ZLinkProviderRelocationRepository(blobs),
                runtime.GetSpotNodeRuntime("entry").Catalog,
                node,
                runtime.Registration.SpotNodes["entry"],
                () => new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
            );
            InstanceSpotActivationOperation Operation(bool request, ulong id) =>
                new(
                    new InstanceSpotActivationTarget(
                        "entry",
                        node.RoutingId,
                        descriptor.LifecycleGeneration,
                        "joined-cold",
                        "Tests.InstanceSpot",
                        descriptor.DescriptorRevision.ToString(
                            System.Globalization.CultureInfo.InvariantCulture
                        )
                    ),
                    node.RoutingId,
                    descriptor.LifecycleGeneration,
                    "source-spot",
                    new MeshOperationId(1571, id),
                    request,
                    request ? id : 0,
                    checked((ulong)DateTimeOffset.UtcNow.AddSeconds(5).ToUnixTimeMilliseconds())
                );
            IReadOnlyList<ReadOnlyMemory<byte>> Payload(bool request)
            {
                object message = request ? new ProbeRouteMessage("query") : new JoinedColdEvent();
                var parts = ZLinkClientCallCodec.EncodeEnvelopeParts(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        request ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                        "entry",
                        ZLinkMessageNameResolver.ResolveFromMessage(message)
                    ),
                    message,
                    runtime.Registration.Codecs
                );
                var result = parts.Select(part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray();
                ZLinkMessageParts.DisposeAll(parts);
                return result;
            }
            var first = target
                .ActivateAsync(Operation(false, 1), null, Payload(false), CancellationToken.None)
                .AsTask();
            await JoinedColdSpot.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var second = target
                .ActivateAsync(Operation(true, 2), null, Payload(true), CancellationToken.None)
                .AsTask();
            JoinedColdSpot.Release.TrySetResult();
            Assert.Equal(RequestResult.Ok, (await first).Result);
            var ready = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("joined-cold")
                )
            );
            Assert.Equal(ZLinkPlacementAllocationState.Active, ready.Snapshot.Allocation.State);
            Assert.True(
                ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                    ready.Snapshot.Payload.Span,
                    out var authority
                )
            );
            Assert.Equal(node.RoutingId, authority.NodeRid);
            Assert.Equal(node.MeshStatus().LifecycleGeneration, authority.NodeGeneration);
            Assert.NotNull(
                await runtime
                    .GetSpotNodeRuntime("entry")
                    .Catalog.TryGetInstanceActivationAsync(
                        "joined-cold",
                        "Tests.InstanceSpot",
                        ready.Snapshot.ObjectGeneration
                    )
            );
            var terminal = await second;
            Assert.Equal(RequestResult.Ok, terminal.Result);
            Assert.Equal(
                "1",
                ZLinkClientCallCodec
                    .DecodeEnvelopeReplyAndDispose<ProbeReply>(
                        terminal.ReplyParts.Select(Message.From).ToArray(),
                        "empty",
                        "failed",
                        runtime.Registration.Codecs
                    )
                    .Value
            );
        }
        finally
        {
            JoinedColdSpot.Release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class JoinedColdSpot(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
    {
        internal static TaskCompletionSource Entered = null!;
        internal static TaskCompletionSource Release = null!;
        internal int Events;
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddPacket<JoinedColdEventHandler>();
            Context.Handlers.AddPacket<JoinedColdRequestHandler>();
        }

        public async ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Entered.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class JoinedActivationNode : CapturingSpotNode, IZLinkBackendSpotNode
    {
        public new IZLinkBackendSpot GetOrCreateReservedSpot(
            string targetSpotId,
            ulong objectGeneration,
            ulong authorityOwnerGeneration,
            out bool created
        )
        {
            var spot = (CapturingSpot)GetOrCreateSpot(targetSpotId, out created);
            spot.LifecycleGeneration = objectGeneration;
            return spot;
        }
    }

    private sealed record JoinedColdEvent;

    private sealed class JoinedColdEventHandler
        : IZLinkSpotPacketHandler<JoinedColdSpot, JoinedColdEvent>
    {
        public ValueTask HandleAsync(
            JoinedColdSpot spot,
            IZLinkMessageContext context,
            JoinedColdEvent message,
            CancellationToken cancellationToken
        )
        {
            ++spot.Events;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class JoinedColdRequestHandler
        : IZLinkSpotRequestHandler<JoinedColdSpot, ProbeRouteMessage, ProbeReply>
    {
        public ValueTask<ProbeReply> HandleAsync(
            JoinedColdSpot spot,
            IZLinkMessageContext context,
            ProbeRouteMessage message,
            CancellationToken cancellationToken
        ) =>
            ValueTask.FromResult(
                new ProbeReply(
                    spot.Events.ToString(System.Globalization.CultureInfo.InvariantCulture)
                )
            );
    }
}
