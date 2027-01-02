using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

public sealed class RouteMeshEndedRouteClaimTests(ITestOutputHelper output)
{
    private const string MeshName = "ended-route";
    private const string ChannelName = "orders";
    private const ulong Lifecycle = 17;
    private static readonly TimeSpan ObservationTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task CoreBufferedChannelSendReachesHandlerOnceAfterSnapshotEndsAdmission()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(RouteMeshEndedRouteClaimTests),
                nameof(CoreBufferedChannelSendReachesHandlerOnceAfterSnapshotEndsAdmission)
            )
        )
            return;

        const PollEventFlags infrastructure =
            PollEventFlags.PollErr
            | PollEventFlags.PollOut
            | PollEventFlags.PollCompletion
            | PollEventFlags.PollRoute
            | PollEventFlags.PollConnect;
        TaskCompletionSource infrastructureApplied = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ObservedRouter? router = null;
        await using var fixture = new Fixture(
            (owner, native) =>
                router = new ObservedRouter(
                    native,
                    owner.PeerRid,
                    () => owner.Route.SelectedGeneration
                ),
            () =>
                new MeshReceiveWakeTests.ControlledReceivePoller(socket =>
                    socket is ObservedRouter decorated ? decorated.Native : socket
                )
                {
                    CaptureIdleWait = true,
                    BeforeWait = () => router?.ObserveReceiveTurnEnd(),
                    AfterModify = events =>
                    {
                        if (events == infrastructure)
                            infrastructureApplied.TrySetResult();
                    },
                }
        );
        var observedRouter = Assert.IsType<ObservedRouter>(router);
        await using var first = fixture.Connect();
        var generation = await fixture.AdmitAsync(first);
        SendChannel(first, "current");
        Assert.Equal("current", await fixture.NextDeliveryAsync());
        await observedRouter.CurrentDataDrained.WaitAsync(ObservationTimeout);

        // Keep Core's input unclaimed while the same receive owner applies the
        // route snapshot, then restore its normal readable interest.
        fixture.Node._poller!.Modify(observedRouter, infrastructure);
        await infrastructureApplied.Task.WaitAsync(ObservationTimeout);
        var receipt = observedRouter.ObserveNextChannelRecord();
        SendChannel(first, "ended");
        first.Close();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration == 0);
        fixture.Node._poller.Modify(observedRouter, infrastructure | PollEventFlags.PollIn);

        var observed = await receipt.WaitAsync(ObservationTimeout);
        output.WriteLine(
            $"Core receipt generation={observed.Receipt}, applied selected generation={observed.Selected}"
        );
        Assert.Equal((generation, 0UL), observed);

        await using var replacement = fixture.Connect();
        Assert.NotEqual(generation, await fixture.AdmitAsync(replacement));
        SendChannel(replacement, "replacement");
        Assert.Equal(
            new[] { "ended", "replacement" },
            await fixture.DeliveriesThroughReplacementAsync()
        );
    }

    [Fact]
    public async Task EndedInstanceSpotFollowRequiresAnAdmittedGeneration()
    {
        await using var fixture = new Fixture();
        var generation = await fixture.AdmitAndCloseAsync();
        Assert.True(fixture.Claims(generation, WireCommand.InstanceSpotFollow));
        await using var replacement = fixture.Connect();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration != 0);
        Assert.False(
            fixture.Claims(fixture.Route.SelectedGeneration, WireCommand.InstanceSpotFollow)
        );
    }

    [Fact]
    public async Task ReplacementChannelSendRequiresLocalAdmission()
    {
        await using var fixture = new Fixture();
        var generation = await fixture.AdmitAndCloseAsync();

        await using var replacement = fixture.Connect();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration != 0);
        SendChannel(replacement, "before-hello");
        fixture.SendAdmission(replacement, WireCommand.Hello);
        await WaitUntilAsync(() =>
            fixture.Node.PeerChannels(fixture.PeerRid, Lifecycle).Length != 0
        );
        Assert.NotEqual(generation, fixture.Route.SelectedGeneration);
        Assert.Equal(0UL, fixture.Route.ReadyGeneration);
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));
        Assert.False(fixture.Claims(generation, WireCommand.ReplyRelay));
        SendChannel(replacement, "locally-admitted");
        Assert.Equal("locally-admitted", await fixture.NextDeliveryAsync());

        await fixture.AnswerHelloAsync(replacement);
        await WaitUntilAsync(() => fixture.Route.ReadyGeneration != 0);
        Assert.False(fixture.Claims(generation, WireCommand.ChannelSend));
        SendChannel(replacement, "replacement");
        Assert.Equal(new[] { "replacement" }, await fixture.DeliveriesThroughReplacementAsync());
    }

    [Fact]
    public async Task HandshakeRequiresTheSelectedGeneration()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, MeshName);
        var rid = RoutingId.From("selected-peer");
        node.ApplySelectedRoutes([new RouterRoute(rid, 2)]);

        foreach (var command in new[] { WireCommand.Hello, WireCommand.Admit, WireCommand.Reject })
        {
            Assert.False(node.TryClaimIngressSource(rid, 1, command, out _));
            Assert.True(node.TryClaimIngressSource(rid, 2, command, out _));
        }
    }

    [Fact]
    public async Task WithdrawalOnlyRetiresTheEndedAdmissionAtItsEndpoint()
    {
        await using var fixture = new Fixture();
        var generation = await fixture.AdmitAndCloseAsync();

        fixture.Node.RemovePeerExpectation(fixture.PeerRid, fixture.PeerEndpoint + "-other");
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));
        fixture.Node.RemovePeerExpectation(fixture.PeerRid, fixture.PeerEndpoint);
        await WaitUntilAsync(() => !fixture.Claims(generation, WireCommand.ChannelSend));
    }

    [Fact]
    public async Task BufferedChannelSendReachesHandlerAfterWithdrawalBeforeEmptyReceiveRetiresAdmission()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(RouteMeshEndedRouteClaimTests),
                nameof(
                    BufferedChannelSendReachesHandlerAfterWithdrawalBeforeEmptyReceiveRetiresAdmission
                )
            )
        )
            return;

        const PollEventFlags infrastructure =
            PollEventFlags.PollErr
            | PollEventFlags.PollOut
            | PollEventFlags.PollCompletion
            | PollEventFlags.PollRoute
            | PollEventFlags.PollConnect;
        TaskCompletionSource infrastructureApplied = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ObservedRouter? router = null;
        await using var fixture = new Fixture(
            (owner, native) =>
                router = new ObservedRouter(
                    native,
                    owner.PeerRid,
                    () => owner.Route.SelectedGeneration
                ),
            () =>
                new MeshReceiveWakeTests.ControlledReceivePoller(socket =>
                    socket is ObservedRouter decorated ? decorated.Native : socket
                )
                {
                    CaptureIdleWait = true,
                    BeforeWait = () => router?.ObserveReceiveTurnEnd(),
                    AfterModify = events =>
                    {
                        if (events == infrastructure)
                            infrastructureApplied.TrySetResult();
                    },
                }
        );
        var observedRouter = Assert.IsType<ObservedRouter>(router);
        await using var first = fixture.Connect();
        var generation = await fixture.AdmitAsync(first);
        SendChannel(first, "current");
        Assert.Equal("current", await fixture.NextDeliveryAsync());
        await observedRouter.CurrentDataDrained.WaitAsync(ObservationTimeout);

        fixture.Node._poller!.Modify(observedRouter, infrastructure);
        await infrastructureApplied.Task.WaitAsync(ObservationTimeout);
        var receipt = observedRouter.ObserveNextChannelRecord();
        SendChannel(first, "ended");
        first.Close();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration == 0);

        fixture.Node.RemovePeerExpectation(fixture.PeerRid, fixture.PeerEndpoint);
        fixture.Node._poller.Modify(observedRouter, infrastructure | PollEventFlags.PollIn);

        var observed = await receipt.WaitAsync(ObservationTimeout);
        Assert.Equal((generation, 0UL), observed);
        Assert.Equal("ended", await fixture.NextDeliveryAsync());
        await WaitUntilAsync(() => !fixture.Claims(generation, WireCommand.ChannelSend));
    }

    [Fact]
    public async Task WithdrawalWhileRouteSelectedRetiresEndedAdmissionAfterEmptyReceive()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(RouteMeshEndedRouteClaimTests),
                nameof(WithdrawalWhileRouteSelectedRetiresEndedAdmissionAfterEmptyReceive)
            )
        )
            return;

        const PollEventFlags infrastructure =
            PollEventFlags.PollErr
            | PollEventFlags.PollOut
            | PollEventFlags.PollCompletion
            | PollEventFlags.PollRoute
            | PollEventFlags.PollConnect;
        TaskCompletionSource infrastructureApplied = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ObservedRouter? router = null;
        await using var fixture = new Fixture(
            (owner, native) =>
                router = new ObservedRouter(
                    native,
                    owner.PeerRid,
                    () => owner.Route.SelectedGeneration
                ),
            () =>
                new MeshReceiveWakeTests.ControlledReceivePoller(socket =>
                    socket is ObservedRouter decorated ? decorated.Native : socket
                )
                {
                    CaptureIdleWait = true,
                    BeforeWait = () => router?.ObserveReceiveTurnEnd(),
                    AfterModify = events =>
                    {
                        if (events == infrastructure)
                            infrastructureApplied.TrySetResult();
                    },
                }
        );
        var observedRouter = Assert.IsType<ObservedRouter>(router);
        await using var first = fixture.Connect();
        var generation = await fixture.AdmitAsync(first);
        fixture.Node.SetPeerExpectation(
            fixture.PeerRid,
            fixture.PeerEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            Lifecycle
        );
        SendChannel(first, "current");
        Assert.Equal("current", await fixture.NextDeliveryAsync());
        await observedRouter.CurrentDataDrained.WaitAsync(ObservationTimeout);

        fixture.Node._poller!.Modify(observedRouter, infrastructure);
        await infrastructureApplied.Task.WaitAsync(ObservationTimeout);
        var receipt = observedRouter.ObserveNextChannelRecord();
        SendChannel(first, "ended");
        fixture.Node.RemovePeerExpectation(fixture.PeerRid, fixture.PeerEndpoint);
        first.Close();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration == 0);
        fixture.Node._poller.Modify(observedRouter, infrastructure | PollEventFlags.PollIn);

        var observed = await receipt.WaitAsync(ObservationTimeout);
        Assert.Equal((generation, 0UL), observed);
        Assert.Equal("ended", await fixture.NextDeliveryAsync());
        await WaitUntilAsync(() => !fixture.Claims(generation, WireCommand.ChannelSend));
    }

    [Fact]
    public async Task ChangedExpectedLifecycleRetiresTheEndedAdmission()
    {
        await using var existingProcessSource = ZLinkProcessExecutionPool.CreateReceiveSource();
        await using var fixture = new Fixture();
        var generation = await fixture.AdmitAndCloseAsync();
        fixture.Node.SetPeerExpectation(
            fixture.PeerRid,
            fixture.PeerEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            Lifecycle
        );
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));
        fixture.Node.SetPeerExpectation(
            fixture.PeerRid,
            fixture.PeerEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            Lifecycle + 1
        );
        Assert.False(fixture.Claims(generation, WireCommand.ChannelSend));
    }

    [Fact]
    public async Task ExpiryOfPendingReplacementRetiresTheEndedAdmission()
    {
        await using var fixture = new Fixture();
        var generation = await fixture.AdmitAndCloseAsync();
        await using var replacement = fixture.Connect();
        fixture.SendAdmission(replacement, WireCommand.Hello);
        await WaitUntilAsync(() =>
            fixture.Node.PeerChannels(fixture.PeerRid, Lifecycle).Length != 0
        );
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));

        var expiredAt = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 60;
        fixture.Node.ProcessInfrastructure(expiredAt);
        Assert.False(fixture.Claims(generation, WireCommand.ChannelSend));
    }

    [Fact]
    public async Task DirectDisconnectOfAdmittedPeerClearsWithdrawnLifecycleRecord()
    {
        await using var fixture = new Fixture();
        await using var first = fixture.Connect();
        await fixture.AdmitAsync(first);

        fixture.Node.DisconnectPeer(fixture.PeerRid);
        Assert.False(fixture.Node.HasWithdrawnAdmittedLifecycle(fixture.PeerRid));
    }

    [Fact]
    public async Task IntentRemovalDefersAndRetiresWhileEndedAdmissionRemains()
    {
        await using var fixture = new Fixture();
        var intentId = fixture.Node.ConnectPeer(
            fixture.PeerEndpoint,
            fixture.PeerRid,
            ZLinkServiceSecurityIdentity.Plaintext
        );
        var generation = await fixture.AdmitAndCloseAsync();
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));

        Assert.False(
            fixture.Node.DisconnectPeerBeforeAdmission(
                fixture.PeerRid,
                fixture.PeerEndpoint,
                Lifecycle
            )
        );
        await WaitUntilAsync(() => !fixture.Claims(generation, WireCommand.ChannelSend));
        Assert.True(
            fixture.Node.DisconnectPeerBeforeAdmission(
                fixture.PeerRid,
                fixture.PeerEndpoint,
                Lifecycle
            )
        );
        Assert.DoesNotContain(fixture.Node.Peers(), peer => peer.ConnectionIntentId == intentId);
    }

    [Fact]
    public async Task PeerOwnerValueSurvivesEndedAdmissionAndPrunesWithoutReconnect()
    {
        await using var fixture = new Fixture();
        var owners = new ZLinkPeerOwnerValues();
        fixture.Node.PeerOwnerValues = owners;

        var descriptor = new ZLinkMeshNodeDescriptor(
            MeshName,
            fixture.PeerRid,
            LifecycleGeneration: Lifecycle,
            DescriptorRevision: 1,
            Endpoint: fixture.PeerEndpoint,
            ChannelWeights: new Dictionary<string, int>(StringComparer.Ordinal)
            {
                [ChannelName] = 100,
            },
            SecurityIdentity: ZLinkServiceSecurityIdentity.Plaintext,
            OwnerId: "peer-owner",
            LeaseGeneration: 1,
            UpdatedAt: DateTimeOffset.UnixEpoch
        );

        await using var first = fixture.Connect();
        var generation = await fixture.AdmitAsync(first);
        fixture.Node.SetPeerExpectation(
            fixture.PeerRid,
            fixture.PeerEndpoint,
            ZLinkServiceSecurityIdentity.Plaintext,
            Lifecycle
        );
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                DateTimeOffset.UtcNow + TimeSpan.FromMinutes(1),
                DateTimeOffset.UtcNow
            )
        );
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), []);
        Assert.NotNull(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));

        first.Close();
        await WaitUntilAsync(() => fixture.Route.SelectedGeneration == 0);
        Assert.True(fixture.Claims(generation, WireCommand.ChannelSend));
        Assert.NotNull(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));

        fixture.Node.PruneMissingOwners();
        Assert.NotNull(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));

        fixture.Node.RemovePeerExpectation(fixture.PeerRid, fixture.PeerEndpoint);
        await WaitUntilAsync(() => !fixture.Claims(generation, WireCommand.ChannelSend));
        Assert.Null(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));
    }

    private static void SendChannel(IDealerSocket dealer, string value)
    {
        var envelope = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            ChannelName,
            nameof(Order),
            ZLinkEnvelopeCodec.DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );
        var parts = ZLinkEnvelopeCodec.EncodeParts(envelope, new Order(value), typeof(Order), null);
        try
        {
            var wire = ZLinkManagedMeshNode.CreateApplicationWire(
                WireCommand.ChannelSend,
                0,
                ChannelName,
                parts,
                default
            );
            try
            {
                dealer.Send().Message(Assert.Single(wire)).Submit();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(wire);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public async Task UnusedConnectingIntentRemovedWhileSameRidAdmittedAtDifferentEndpoint()
    {
        await using var fixture = new Fixture();
        var owners = new ZLinkPeerOwnerValues();
        fixture.Node.PeerOwnerValues = owners;

        var descriptor = new ZLinkMeshNodeDescriptor(
            MeshName,
            fixture.PeerRid,
            LifecycleGeneration: Lifecycle,
            DescriptorRevision: 1,
            Endpoint: fixture.PeerEndpoint,
            ChannelWeights: new Dictionary<string, int>(StringComparer.Ordinal)
            {
                [ChannelName] = 100,
            },
            SecurityIdentity: ZLinkServiceSecurityIdentity.Plaintext,
            OwnerId: "peer-owner",
            LeaseGeneration: 1,
            UpdatedAt: DateTimeOffset.UnixEpoch
        );

        await using var peerAtB = fixture.Connect();
        _ = await fixture.AdmitAsync(peerAtB);
        owners.ObserveDescriptors(MeshName, owners.BeginRead(), [descriptor]);
        owners.ObserveOwnerLease(
            descriptor.OwnerId,
            owners.BeginRead(),
            new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration),
                DateTimeOffset.UtcNow + TimeSpan.FromMinutes(1),
                DateTimeOffset.UtcNow
            )
        );
        Assert.NotNull(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));

        // Add an unused Connecting intent at endpoint A for the same RID while B is admitted.
        var intentA = fixture.Node.ConnectPeer(
            $"inproc://unused-intent-{Guid.NewGuid():N}",
            fixture.PeerRid
        );

        Assert.True(fixture.Node.RemovePeerConnectionIfNotAdmitted(intentA));
        Assert.NotEqual(0UL, fixture.Route.ReadyGeneration);
        Assert.NotNull(owners.TryGetRemembered(MeshName, fixture.PeerRid, Lifecycle));
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(ObservationTimeout);
        while (!condition())
            await Task.Delay(1, timeout.Token);
    }

    private sealed record Order(string Value);

    private sealed class OrderHandler(Channel<string> deliveries) : IZLinkSendHandler<Order>
    {
        public ValueTask HandleAsync(
            Order message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            deliveries.Writer.TryWrite(message.Value);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly IContext _context = Systems.Zlink.Zlink.CreateContext();
        private readonly string _endpoint = $"inproc://ended-route-{Guid.NewGuid():N}";
        private readonly ZLinkMeshDispatchPump _pump;
        private readonly ServiceProvider _services;
        private readonly ZLinkRuntimeTaskRunner _runner;
        private readonly ZLinkRuntimeErrorSink _errors = new();
        private readonly Channel<string> _deliveries = Channel.CreateUnbounded<string>();
        internal readonly RoutingId PeerRid = RoutingId.From($"peer-{Guid.NewGuid():N}");
        internal readonly ZLinkManagedMeshNode Node;
        internal ZLinkPeerRouteObservation Route => Node.ObservePeerRoute(PeerRid);
        internal string PeerEndpoint => _endpoint + "-peer";

        internal Fixture(
            Func<Fixture, IRouterSocket, IRouterSocket>? decorate = null,
            Func<IPoller>? receivePollerFactory = null
        )
        {
            IContext context = decorate is null
                ? _context
                : new CapturingRouterContext(_context, router => decorate(this, router));
            Node = new ZLinkManagedMeshNode(
                context,
                MeshName,
                receivePollerFactory: receivePollerFactory
            );
            Node.SetRoutingId(RoutingId.From($"node-{Guid.NewGuid():N}"));
            Node.SetBind(_endpoint);
            Node.AddChannel(ChannelName);
            Node.Start();
            _pump = new ZLinkMeshDispatchPump(Node, new ZLinkMeshCompletionTable());
            _services = new ServiceCollection()
                .AddSingleton(_deliveries)
                .AddTransient<OrderHandler>()
                .BuildServiceProvider();
            var registration = new ZLinkFrameworkRegistration();
            var nodeRegistration = new ZLinkSpotNodeRegistration
            {
                SpotNodeName = MeshName,
                RoutingId = Node.RoutingId,
            };
            var channel = new ZLinkMeshChannelMembership { ChannelName = ChannelName };
            channel.SendHandlers.Add(new(typeof(OrderHandler), typeof(Order), null, nameof(Order)));
            nodeRegistration.ChannelMemberships.Add(channel);
            var runtime = new ZLinkFrameworkRuntime(
                _services,
                null!,
                registration,
                new ZLinkHandlerRegistry([]),
                new ZLinkHandlerDispatcher(
                    _services.GetRequiredService<IServiceScopeFactory>(),
                    registration
                )
            );
            _runner = new ZLinkRuntimeTaskRunner(_errors, CancellationToken.None);
            var dispatcher = ZLinkMeshNodeRouteDispatcher.Create(
                _services,
                registration,
                nodeRegistration,
                runtime,
                _runner
            )!;
            _pump.SetNodeRouteHandler(
                (records, cancellationToken) =>
                {
                    foreach (var record in records)
                    {
                        Assert.Equal(ChannelName, record.ChannelName);
                        Assert.Equal(PeerRid, record.SourceNodeRid);
                        Assert.Equal(Lifecycle, record.SourceNodeGeneration);
                    }
                    return dispatcher.DispatchBatchAsync(records, cancellationToken);
                },
                _runner
            );
            _pump.EnsureStarted();
        }

        internal IDealerSocket Connect()
        {
            var dealer = _context.CreateDealerSocket();
            dealer.SetRoutingId(PeerRid);
            dealer.Connect(_endpoint);
            return dealer;
        }

        internal void SendAdmission(IDealerSocket dealer, WireCommand command)
        {
            using var head = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                ZLinkServiceWireCodec.EncodeRouteAdmission(
                    command,
                    MeshName,
                    PeerEndpoint,
                    Lifecycle,
                    1,
                    new Dictionary<string, uint> { [ChannelName] = 100 }
                )
            );
            dealer.Send().Message(head).Submit();
        }

        internal async Task AnswerHelloAsync(IDealerSocket dealer)
        {
            using var response = await RawMeshPeerAdmission.CompleteAsync(
                dealer,
                () =>
                {
                    SendAdmission(dealer, WireCommand.Admit);
                    return Task.CompletedTask;
                }
            );
        }

        internal async Task<ulong> AdmitAsync(IDealerSocket dealer)
        {
            SendAdmission(dealer, WireCommand.Hello);
            await AnswerHelloAsync(dealer);
            await WaitUntilAsync(() => Route.ReadyGeneration != 0);
            return Route.ReadyGeneration;
        }

        internal async Task<ulong> AdmitAndCloseAsync()
        {
            await using var dealer = Connect();
            var generation = await AdmitAsync(dealer);
            dealer.Close();
            await WaitUntilAsync(() => Route.SelectedGeneration == 0);
            return generation;
        }

        internal bool Claims(ulong routeGeneration, WireCommand command) =>
            Node.TryClaimIngressSource(PeerRid, routeGeneration, command, out _);

        internal Task<string> NextDeliveryAsync() =>
            _deliveries.Reader.ReadAsync().AsTask().WaitAsync(ObservationTimeout);

        internal async Task<string[]> DeliveriesThroughReplacementAsync()
        {
            var deliveries = new List<string>();
            string delivery;
            do
            {
                delivery = await NextDeliveryAsync();
                deliveries.Add(delivery);
            } while (delivery != "replacement");
            return deliveries.ToArray();
        }

        public async ValueTask DisposeAsync()
        {
            await _pump.DisposeAsync();
            await _runner.StopAsync();
            await Node.DisposeAsync();
            await _services.DisposeAsync();
            await _context.DisposeAsync();
            _errors.Dispose();
        }
    }

    private sealed class ObservedRouter(
        IRouterSocket inner,
        RoutingId peer,
        Func<ulong> appliedGeneration
    ) : PressureRouter(inner)
    {
        private readonly TaskCompletionSource _currentDataDrained = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private bool _readCurrentData;
        private TaskCompletionSource<(ulong Receipt, ulong Selected)>? _nextReceipt;
        internal IRouterSocket Native => inner;
        internal Task CurrentDataDrained => _currentDataDrained.Task;

        internal void ObserveReceiveTurnEnd()
        {
            if (Volatile.Read(ref _readCurrentData))
                _currentDataDrained.TrySetResult();
        }

        internal Task<(ulong Receipt, ulong Selected)> ObserveNextChannelRecord()
        {
            var receipt = new TaskCompletionSource<(ulong, ulong)>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Volatile.Write(ref _nextReceipt, receipt);
            return receipt.Task;
        }

        public override bool Recv(Received result, RecvFlags flags = RecvFlags.None)
        {
            if (!base.Recv(result, flags))
                return false;
            if (
                result.RoutingId == peer
                && ZLinkServiceWireCodec.TryDecodeWireRecord(
                    result.Parts,
                    out var wire,
                    out _,
                    out _
                )
                && wire.ChannelSend is not null
            )
            {
                Volatile.Write(ref _readCurrentData, true);
                Interlocked
                    .Exchange(ref _nextReceipt, null)
                    ?.TrySetResult((result.RouteGeneration, appliedGeneration()));
            }
            return true;
        }
    }
}
