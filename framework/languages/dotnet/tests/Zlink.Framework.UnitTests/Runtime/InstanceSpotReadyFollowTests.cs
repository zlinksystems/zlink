using System.Diagnostics;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class InstanceSpotReadyFollowTests
{
    [Theory]
    [InlineData("follow")]
    [InlineData("committed-staging")]
    [InlineData("follow-without-intent")]
    [InlineData("direct")]
    [InlineData("direct-during-publication")]
    [InlineData("wrong-direct-owner-during-publication")]
    [InlineData("no-route")]
    [InlineData("expired")]
    [InlineData("generation-mismatch")]
    [InlineData("hop-limit")]
    [InlineData("loop")]
    [InlineData("held-ready")]
    public async Task Ready_send_after_relocation_uses_the_expected_route(string scenario)
    {
        var flowPath = Path.Combine(
            Path.GetTempPath(),
            $"ready-follow-{scenario}-{Guid.NewGuid():N}.flow"
        );
        using var listener = new TestHostMessageFlowListener(flowPath);
        var roots = new SynchronizedRelocationStore();
        await using var previous = await SpotCloseHost.StartAsync(
            relocationStore: roots,
            relocateInstances: true
        );
        var duration = scenario switch
        {
            "no-route" => TimeSpan.Zero,
            "expired" => TimeSpan.FromMilliseconds(100),
            _ => TimeSpan.FromSeconds(30),
        };
        var locations = previous.Runtime.Registration.Locations.Options;
        locations.RouteCacheMaxAge = TimeSpan.Zero;
        locations.MessageFollowDuration = duration;
        const string spotId = "relocated-ready-send";
        const string marker = "sent-after-relocation";
        ZLinkInstanceSpotActivation? previousActivation = null;
        previous.State.OnInstanceConstructed = context =>
            previousActivation = Assert.IsType<ZLinkInstanceSpotActivation>(context);
        var initial = await previous.RequestInstanceAsync(spotId);
        var previousRuntime = previous.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var previousNode = Assert
            .IsType<ZLinkBackendSpotNodeWrapper>(previousRuntime.Node)
            .NativeNode;
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await previous
                    .Runtime.Registration.Locations.ResolveStore()!
                    .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
            )
            .Snapshot;
        var snapshot = new ZLinkSpotHandleSnapshot(
            SpotCloseHost.MeshName,
            previousNode.RoutingId,
            spotId,
            initial.Generation,
            ZLinkSpotKind.Instance,
            authority.AuthorityOwnerGeneration,
            previousNode.Status().LifecycleGeneration,
            checked((ulong)authority.OwnerLeaseGeneration),
            authority.OwnerId,
            authority.StoreVersion
        );
        await using var target = await SpotCloseHost.StartAsync(
            previous.Store,
            relocationStore: roots,
            relocateInstances: true
        );
        await using var caller = await SpotCloseHost.StartAsync(previous.Store, clientOnly: true);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await previous.WaitForPeerAsync(target, deadline.Token);
        var checkDirectOwnerFence = scenario == "wrong-direct-owner-during-publication";
        var direct = checkDirectOwnerFence || scenario is "direct" or "direct-during-publication";
        await caller.WaitForPeerAsync(direct ? target : previous, deadline.Token);
        var resolver = caller.Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>();
        var spotKey = new ZLinkSpotLocationKey(spotId);
        if (scenario == "follow")
            Assert.Equal(
                snapshot.NodeRid,
                (await resolver.ResolveSpotRowAsync(spotKey))!.OwnerNodeRid
            );
        var checkFollowFence = scenario == "committed-staging";
        var holdPublication =
            checkFollowFence || checkDirectOwnerFence || scenario == "direct-during-publication";
        var targetNode = target.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        var prepared = new TaskCompletionSource<ZLinkInstanceSpotActivation>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (holdPublication)
        {
            target.State.OnInstanceConstructed = context =>
                prepared.TrySetResult(Assert.IsType<ZLinkInstanceSpotActivation>(context));
            previous.Store.HoldAfterPut = true;
            previous.Store.HoldAfterAggregateCommitForOwner = targetNode.RoutingId;
            previous.Store.HoldNextPutFor = spotId;
        }

        var relocation = previousRuntime
            .Catalog.TryRelocateForRetireAsync(
                new ZLinkRelocationTargetSelection(
                    ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    target.Runtime.Registration.ApplicationVersion
                ),
                ZLinkSpotRelocationPhase.Aggregates,
                deadline.Token
            )
            .AsTask();
        if (holdPublication)
        {
            try
            {
                await previous.Store.PutHeld.Task.WaitAsync(deadline.Token);
                var staged = await prepared.Task.WaitAsync(deadline.Token);
                Assert.True(staged.PendingApplicationCompletion.IsCompleted);
                Assert.Equal(1UL, (await relocation.WaitAsync(deadline.Token)).CommittedUnitCount);

                var readyRoute = direct ? await ReadCommittedRouteAsync() : snapshot;
                if (checkDirectOwnerFence)
                    readyRoute = readyRoute with { OwnerId = "wrong-owner" };
                await SubmitReadyAsync(readyRoute);
                await WaitUntilAsync(
                    () =>
                        !staged.PendingApplicationCompletion.IsCompleted || FindDrops().Length != 0,
                    deadline.Token
                );
                if (checkDirectOwnerFence)
                {
                    Assert.Single(FindDrops());
                    Assert.True(staged.PendingApplicationCompletion.IsCompleted);
                }
                else
                {
                    Assert.Empty(FindDrops());
                    Assert.False(staged.PendingApplicationCompletion.IsCompleted);
                }
                Assert.DoesNotContain(marker, previous.State.InstanceHandlerMarkers);
                Assert.DoesNotContain(marker, target.State.InstanceHandlerMarkers);

                if (checkFollowFence)
                {
                    var committed = await ReadCommittedRouteAsync();
                    var targetReceiver = Assert
                        .IsType<ZLinkBackendSpotNodeWrapper>(targetNode)
                        .NativeNode;
                    await SendFollowAsync(
                        targetReceiver,
                        committed with
                        {
                            AuthorityOwnerGeneration = committed.AuthorityOwnerGeneration + 1,
                        },
                        hop: 1,
                        "wrong-fence"
                    );
                    Assert.Single(FindDrops());
                    Assert.DoesNotContain(marker, target.State.InstanceHandlerMarkers);
                }
            }
            finally
            {
                previous.Store.ReleasePut.TrySetResult();
            }
        }
        var relocated = await relocation;
        Assert.True(relocated.Completed, relocated.ToString());
        Assert.Equal(1UL, relocated.CommittedUnitCount);
        if (scenario == "expired")
        {
            // Measure the full monotonic Follow duration from the confirmed commit.
            var completedAt = Stopwatch.GetTimestamp();
            await WaitUntilAsync(
                () => Stopwatch.GetElapsedTime(completedAt) >= duration,
                deadline.Token
            );
        }

        if (scenario == "loop")
        {
            Assert
                .IsType<ZLinkInstanceSpotActivation>(previousActivation)
                .BeginMessageFollow(
                    snapshot.NodeRid,
                    snapshot.NodeGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    new(authority.OwnerId, authority.OwnerLeaseGeneration)
                );
        }

        if (scenario == "held-ready")
        {
            var activation = Assert.IsType<ZLinkInstanceSpotActivation>(previousActivation);
            var callerNode = caller.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
            using var held = new ZLinkBackendRouteReceived(
                SignalParts(marker),
                callerNode.RoutingId,
                "source-spot",
                null,
                null,
                targetNodeGeneration: snapshot.NodeGeneration,
                authorityOwnerGeneration: snapshot.AuthorityOwnerGeneration,
                ownerLeaseGeneration: snapshot.OwnerLeaseGeneration,
                sourceNodeGeneration: callerNode.MeshStatus().LifecycleGeneration,
                readyInstanceRoute: ZLinkServiceWireCodec.CreateInstanceReadyRoute(
                    snapshot,
                    instanceIntent: false
                )
            );
            // Submit at the existing post-freeze relay boundary.
            Assert.True(activation.HandleMessageFollow(held));
        }
        else if (scenario is "hop-limit" or "loop" or "expired" or "no-route")
        {
            await SendFollowAsync(
                previousNode,
                snapshot,
                hop: scenario == "hop-limit" ? (byte)8 : (byte)1,
                marker
            );
        }
        else if (!holdPublication)
        {
            var route = scenario switch
            {
                "direct" => await ReadCommittedRouteAsync(),
                "generation-mismatch" => snapshot with { Generation = snapshot.Generation + 1 },
                _ => snapshot,
            };
            await SubmitReadyAsync(route);
        }

        using var handlerDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        await WaitUntilAsync(
            () =>
                target.State.InstanceHandlerMarkers.Contains(marker)
                || FindDrops().Length > (checkFollowFence ? 1 : 0),
            handlerDeadline.Token
        );
        MessageFlowDeliveryTests.WaitForDelivery();
        if (
            scenario
            is "direct"
                or "direct-during-publication"
                or "follow"
                or "follow-without-intent"
                or "committed-staging"
                or "held-ready"
        )
        {
            Assert.True(
                target.State.InstanceHandlerMarkers.Contains(marker),
                "The relocated Instance Spot did not receive the Ready send."
            );
            Assert.Single(target.State.InstanceHandlerMarkers, value => value == marker);
            Assert.Equal(checkFollowFence ? 1 : 0, FindDrops().Length);
            Assert.DoesNotContain("wrong-fence", target.State.InstanceHandlerMarkers);
        }
        else
        {
            Assert.Single(FindDrops());
            Assert.DoesNotContain(marker, target.State.InstanceHandlerMarkers);
        }
        if (scenario == "follow")
            Assert.Equal(
                snapshot.NodeRid,
                (await resolver.ResolveSpotRowAsync(spotKey))!.OwnerNodeRid
            );
        Assert.DoesNotContain(marker, previous.State.InstanceHandlerMarkers);

        async Task<ZLinkSpotHandleSnapshot> ReadCommittedRouteAsync()
        {
            var committed = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await target
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            Assert.Equal(targetNode.RoutingId, committed.Allocation.Descriptor.Rid);
            Assert.NotEqual(snapshot.AuthorityOwnerGeneration, committed.AuthorityOwnerGeneration);
            Assert.Equal(snapshot.Generation, committed.ObjectGeneration);
            return snapshot with
            {
                NodeRid = committed.Allocation.Descriptor.Rid,
                NodeGeneration = committed.Allocation.DescriptorLifecycleGeneration,
                AuthorityOwnerGeneration = committed.AuthorityOwnerGeneration,
                OwnerLeaseGeneration = checked((ulong)committed.OwnerLeaseGeneration),
                OwnerId = committed.OwnerId,
                StoreVersion = committed.StoreVersion,
            };
        }

        async Task SubmitReadyAsync(ZLinkSpotHandleSnapshot route)
        {
            var handle = new ZLinkResolvedSpotHandle(
                route,
                1,
                _ =>
                    throw new InvalidOperationException(
                        "The test must submit the cached Ready route."
                    )
            );
            await new ZLinkRouteSpotSendCall<SpotCloseProbeSignal>(
                caller.Runtime,
                handle,
                new(marker),
                instanceSpotType: scenario != "follow-without-intent" ? string.Empty : null
            ).Async();
        }

        async Task SendFollowAsync(
            ZLinkManagedMeshNode receiver,
            ZLinkSpotHandleSnapshot route,
            byte hop,
            string payloadMarker
        )
        {
            var callerNode = caller.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
            await using var context = Systems.Zlink.Zlink.CreateContext();
            using var forwarder = context.CreateDealerSocket();
            using var completion = new TestCompletionPollerDriver(forwarder);
            await AdmitForwarderAsync(
                forwarder,
                Assert.IsType<string>(receiver.Status().LocalEndpoint),
                SpotCloseHost.MeshName,
                deadline.Token
            );
            await WaitUntilAsync(
                () => receiver.ObservePeerRoute(forwarder.GetRoutingId()).ReadyGeneration != 0,
                deadline.Token
            );
            var follow = CreateFollow(
                callerNode.RoutingId,
                callerNode.MeshStatus().LifecycleGeneration,
                route,
                hop
            );

            var parts = SignalParts(payloadMarker);
            try
            {
                using var payload = Message.From(
                    ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(parts)
                );
                using var record = ZLinkRecordCodec.Encode(
                    ZLinkRecordKind.Service,
                    follow.ToByteArray(),
                    payload.AsReadOnlySpan()
                );
                await forwarder.Send().Message(record).Async(deadline.Token).Admitted;
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }

            // Admitted ends at the local send queue. Keep the socket open until the
            // receiver has reported the drop.
            await WaitUntilAsync(() => FindDrops().Length != 0, deadline.Token);
        }

        IReadOnlyList<Message> SignalParts(string payloadMarker) =>
            ZLinkClientCallCodec.EncodeEnvelopeParts(
                ZLinkClientCallCodec.CreateEnvelope(
                    TimeProvider.System,
                    ZLinkMessageKind.Command,
                    SpotCloseHost.MeshName,
                    nameof(SpotCloseProbeSignal)
                ),
                new SpotCloseProbeSignal(payloadMarker),
                caller.Runtime.Registration.Codecs
            );

        string[] FindDrops() =>
            listener
                .ReadLines()
                .Where(line =>
                    line.Contains("event=zlink.dispatch_error", StringComparison.Ordinal)
                    && line.Contains($"\"spot_id\":\"{spotId}\"", StringComparison.Ordinal)
                    && line.Contains("\"action\":\"drop\"", StringComparison.Ordinal)
                )
                .ToArray();
    }

    [Theory]
    [InlineData(1, 5, true)]
    [InlineData(1, 4, false)]
    [InlineData(0, 5, false)]
    [InlineData(9, 5, false)]
    [InlineData(56, 5, false)]
    [InlineData(255, 5, false)]
    public async Task Follow_requires_an_exact_fence_and_keeps_the_original_sender(
        byte wireValue,
        ulong objectGeneration,
        bool accepted
    )
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var target = new ZLinkManagedMeshNode(context, "follow-wire");
        await using var monitor = target.OpenMonitor();
        var targetRid = RoutingId.From("follow-target");
        target.SetRoutingId(targetRid);
        target.SetObjectRole(ZLinkMeshNodeObjectRole.Client);
        var endpoint = $"inproc://follow-{Guid.NewGuid():N}";
        target.SetBind(endpoint);
        target.Start();
        target.SetLocalOwnerLeaseGeneration(7);
        using var spot = target.GetOrCreateReservedSpot("instance", 5, 13, out _);

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var forwarder = context.CreateDealerSocket();
        using var completion = new TestCompletionPollerDriver(forwarder);
        await AdmitForwarderAsync(forwarder, endpoint, "follow-wire", deadline.Token);

        var original = RoutingId.From("original-source");
        var snapshot = new ZLinkSpotHandleSnapshot(
            "follow-wire",
            targetRid,
            "instance",
            objectGeneration,
            ZLinkSpotKind.Instance,
            13,
            target.Status().LifecycleGeneration,
            7
        );
        var invalidHop = wireValue is 0 or 9;
        var reservedCommand = wireValue >= 56;
        var metadata = new Pb.MetadataFrame
        {
            Items =
            {
                new Pb.MetadataEntry { Key = "test", Value = "follow" },
            },
        };
        var record = CreateFollow(
            original,
            19,
            snapshot,
            invalidHop || reservedCommand ? (byte)1 : wireValue
        );
        record.InstanceSpotFollow.Metadata = metadata;
        using var body = Message.From(new byte[] { 42 });
        var payloadBytes = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([body]);
        var validationContext = new ValidatorContext { PayloadBytes = payloadBytes.Length };
        Assert.Null(ServiceWireValidator.Validate(record, validationContext));
        if (invalidHop)
        {
            record.InstanceSpotFollow.MessageFollowHopCount = wireValue;
            Assert.Equal(
                "hop-count",
                ServiceWireValidator.Validate(record, validationContext)?.Rule
            );
        }

        var header = record.ToByteArray();
        if (reservedCommand)
        {
            using var stream = new MemoryStream();
            using var writer = new CodedOutputStream(stream);
            writer.WriteTag(wireValue, WireFormat.WireType.LengthDelimited);
            writer.WriteMessage(record.InstanceSpotFollow);
            writer.Flush();
            header = stream.ToArray();
        }

        var flowPath = Path.Combine(Path.GetTempPath(), $"instance-follow-{Guid.NewGuid():N}.flow");
        using var listener = new TestHostMessageFlowListener(flowPath);
        var options = new ZLinkDispatchOptionsModel();
        options.Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
        target.SetLogicalMulticastDispatchErrors(
            new ZLinkDispatchErrorReporter(options),
            "follow-wire"
        );
        var protocolErrors = monitor.Status().ProtocolErrors;
        var sends = accepted ? 2UL : 1UL;
        for (var index = 0UL; index < sends; index++)
        {
            using var wire = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, header, payloadBytes);
            await forwarder.Send().Message(wire).Async(deadline.Token).Admitted;
        }

        await WaitUntilAsync(
            () =>
                target.Status().PendingApplicationMessages >= sends
                || monitor.Status().ProtocolErrors != protocolErrors
                || listener.ReadLines().Length != 0,
            deadline.Token
        );
        if (invalidHop || reservedCommand)
        {
            Assert.Equal(protocolErrors + 1, monitor.Status().ProtocolErrors);
            Assert.Equal(0UL, target.Status().PendingApplicationMessages);
            return;
        }

        Assert.Equal(protocolErrors, monitor.Status().ProtocolErrors);
        if (!accepted)
        {
            MessageFlowDeliveryTests.WaitForDelivery();
            var diagnostic = Assert.Single(listener.ReadLines());
            Assert.Contains("event=zlink.dispatch_error", diagnostic);
            Assert.Contains("\"action\":\"drop\"", diagnostic);
            Assert.Equal(0UL, target.Status().PendingApplicationMessages);
            return;
        }

        using var ready = new MeshReadyBatch();
        target.DrainReady(MeshReadyDomains.Application, ready, RecvFlags.DontWait);
        Assert.Equal(1, ready.Count);
        using var claim = ready.TakeClaim(0);
        using var received = new MeshReceiveBatch();
        var delivered = 0;
        while (claim.Receive(received, RecvFlags.DontWait))
        {
            for (var index = 0; index < received.Count; index++)
            {
                var message = received[index];
                Assert.Equal(MeshRecordKind.SpotSend, message.Kind);
                Assert.Equal(original, message.SourceNodeRid);
                Assert.Equal(19UL, message.SourceBindingGeneration);
                Assert.Equal("source-spot", message.SourceSpotId);
                Assert.Equal(default, message.OperationId);
                Assert.Equal(0UL, message.ReplyRouteId);
                Assert.Equal(metadata, message.ApplicationMetadata);
                var parts = received.RetainMessage(index);
                try
                {
                    Assert.Equal(new byte[] { 42 }, Assert.Single(parts).ToArray());
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(parts);
                }
                delivered++;
            }
        }
        Assert.Equal(2, delivered);
    }

    private static Pb.ServiceRecord CreateFollow(
        RoutingId original,
        ulong sourceGeneration,
        ZLinkSpotHandleSnapshot target,
        byte hop
    ) =>
        new()
        {
            InstanceSpotFollow = new()
            {
                SourceNodeGeneration = sourceGeneration,
                SourceNodeRid = ByteString.CopyFrom(original.ToBytes()),
                SourceSpotId = "source-spot",
                MessageFollowHopCount = hop,
                TargetSpot = new()
                {
                    SpotId = target.SpotId,
                    SpotObjectGeneration = target.Generation,
                    TargetNodeRid = ByteString.CopyFrom(target.NodeRid.ToBytes()),
                    TargetNodeGeneration = target.NodeGeneration,
                    ExpectedAuthorityOwnerGeneration = target.AuthorityOwnerGeneration,
                    ExpectedOwnerLeaseGeneration = target.OwnerLeaseGeneration,
                },
                PayloadDescriptor = new()
                {
                    PacketName = ServiceWireValidator.CONSTANTS.frameworkMultipartPacketName,
                    ContentType = ServiceWireValidator.CONSTANTS.frameworkMultipartContentType,
                },
            },
        };

    private static async Task AdmitForwarderAsync(
        IDealerSocket forwarder,
        string endpoint,
        string mesh,
        CancellationToken cancellationToken
    )
    {
        var id = Guid.NewGuid().ToString("N");
        forwarder.SetRoutingId(RoutingId.From($"forwarder-{id}"));
        forwarder.Connect(endpoint);
        var advertised = $"inproc://follow-forwarder-{id}";
        using var hello = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Hello,
                mesh,
                advertised,
                lifecycleGeneration: 11,
                descriptorRevision: 1,
                new Dictionary<string, uint>(StringComparer.Ordinal),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await forwarder.Send().Message(hello).Async(cancellationToken).Admitted;
        using var admission = await RawMeshPeerAdmission.CompleteAsync(
            forwarder,
            mesh,
            advertised,
            lifecycleGeneration: 11
        );
    }

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        CancellationToken cancellationToken
    )
    {
        while (!condition())
            await Task.Delay(10, cancellationToken);
    }
}
