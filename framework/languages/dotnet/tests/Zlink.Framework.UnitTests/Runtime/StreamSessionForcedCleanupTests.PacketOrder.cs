using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.UnitTests;

// #846: STREAM session §4 delivers the packets of one connection in order, also those that
// arrive while its session is being created.
public sealed partial class StreamSessionForcedCleanupTests
{
    private static readonly TimeSpan PacketOrderWait = TimeSpan.FromSeconds(10);

    // A hold lasts until the test or the fixture releases it. This limit only ends a hold that
    // nothing releases, so it exceeds the sum of the waits during one hold (at most six).
    private static readonly TimeSpan PacketOrderHoldLimit = PacketOrderWait * 12;

    [Fact]
    public async Task Session_table_queues_packets_behind_a_queued_packet_of_the_same_connection()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var table = new ZLinkStreamSessionTable(
            provider,
            new TestStreamSocket(),
            typeof(DrainRaceSession),
            runtime.DrainAdmission,
            "test",
            TimeProvider.System,
            actorDispatchEnabled: false,
            errorSink: runtime.ErrorSink
        );
        var peer = RoutingId.From("packet-order-peer");
        var other = RoutingId.From("packet-order-other");

        Assert.True((await table.TryGetOrQueuePacketAsync(peer)).Accepted);
        await using var session = await table.GetOrCreateAsync(peer, CancellationToken.None);
        await using var otherSession = await table.GetOrCreateAsync(other, CancellationToken.None);
        Assert.NotNull(session);
        Assert.NotNull(otherSession);

        Assert.True((await table.TryGetOrQueuePacketAsync(peer)).Accepted);
        Assert.Same(otherSession, (await table.TryGetOrQueuePacketAsync(other)).Session);
        await table.CompleteQueuedPacketAsync(peer);
        Assert.True((await table.TryGetOrQueuePacketAsync(peer)).Accepted);
        await table.CompleteQueuedPacketAsync(peer);
        await table.CompleteQueuedPacketAsync(peer);
        Assert.Same(session, (await table.TryGetOrQueuePacketAsync(peer)).Session);
    }

    [Fact]
    public async Task Disconnected_rid_with_queued_packet_survives_more_than_4096_disconnects()
    {
        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var table = new ZLinkStreamSessionTable(
            provider,
            new TestStreamSocket(),
            typeof(DrainRaceSession),
            runtime.DrainAdmission,
            "test",
            TimeProvider.System,
            actorDispatchEnabled: false,
            errorSink: runtime.ErrorSink
        );
        var protectedPeer = RoutingId.From("protected-disconnected-peer");

        Assert.True((await table.TryGetOrQueuePacketAsync(protectedPeer)).Accepted);
        await table.TryResolveMonitorSessionAsync(protectedPeer);
        for (var index = 0; index < 4097; index++)
            await table.TryResolveMonitorSessionAsync(RoutingId.From($"ended-peer-{index}"));

        Assert.False((await table.TryGetOrQueuePacketAsync(protectedPeer)).Accepted);
        await table.CompleteQueuedPacketAsync(protectedPeer);
        Assert.False((await table.TryGetOrQueuePacketAsync(protectedPeer)).Accepted);

        for (var index = 0; index < 4095; index++)
            await table.TryResolveMonitorSessionAsync(RoutingId.From($"ended-peer-later-{index}"));
        Assert.False((await table.TryGetOrQueuePacketAsync(protectedPeer)).Accepted);
        await table.TryResolveMonitorSessionAsync(RoutingId.From("ended-peer-later-boundary"));
        Assert.True((await table.TryGetOrQueuePacketAsync(protectedPeer)).Accepted);
    }

    [Fact]
    public async Task Packet_received_while_disconnected_is_rejected()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-disconnected-packet");
        await fixture.ConnectAsync(peer);
        await fixture.WaitCreatedAsync(peer);
        var hold = fixture.HoldDisconnected(peer);

        fixture.EmitDisconnected(peer);
        await hold.Entered.Task.WaitAsync(PacketOrderWait);
        await fixture.AdmitAsync(peer, "during-disconnect");
        Assert.Equal(0UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);

        await hold.ReleaseCallbackAsync();
        var barrier = RoutingId.From("packet-order-disconnected-packet-barrier");
        await fixture.ConnectAsync(barrier);
        await fixture.AdmitAsync(barrier, "barrier");
        Assert.Equal(new[] { "barrier" }, await fixture.ReceiveAsync(1));
        Assert.Equal(1, fixture.CreatedCount(peer));
    }

    [Fact]
    public async Task Packets_that_find_a_new_session_stay_behind_a_packet_still_in_ingress()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-peer");

        await using (await fixture.HoldIngressAsync("packet-order-hold-1"))
        {
            await fixture.AdmitAsync(peer, "1");
            await fixture.ConnectAsync(peer);
            await fixture.AdmitAsync(peer, "2");
            await fixture.AdmitAsync(peer, "3");
        }
        Assert.Equal(new[] { "1", "2", "3" }, await fixture.ReceiveAsync(3));

        // The ingress queue holds nothing of this peer now, so another connection cannot delay it.
        await using (await fixture.HoldIngressAsync("packet-order-hold-2"))
        {
            await fixture.AdmitAsync(peer, "4");
            Assert.Equal(new[] { "4" }, await fixture.ReceiveAsync(1));
        }
    }

    [Fact]
    public async Task Packet_queued_before_disconnect_is_not_delivered_after_disconnect()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-queued-before-disconnect");

        await using (await fixture.HoldIngressAsync("packet-order-disconnect-blocker"))
        {
            await fixture.AdmitAsync(peer, "stale-before-disconnect");
            fixture.EmitDisconnected(peer);
            var barrier = RoutingId.From("packet-order-disconnect-barrier");
            await fixture.ConnectAsync(barrier);
            await fixture.AdmitAsync(barrier, "barrier");
        }

        Assert.Equal(new[] { "barrier" }, await fixture.ReceiveAsync(1));
        Assert.Equal(0, fixture.CreatedCount(peer));
    }

    [Fact]
    public async Task Disconnect_during_session_creation_drops_the_old_packet()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-creation-disconnect");
        var hold = fixture.HoldCreation(peer);
        await fixture.AdmitAsync(peer, "stale-during-creation");
        await hold.Entered.Task.WaitAsync(PacketOrderWait);

        fixture.EmitDisconnected(peer);
        var barrier = RoutingId.From("packet-order-creation-barrier");
        await fixture.ConnectAsync(barrier);
        await fixture.AdmitAsync(barrier, "barrier");
        hold.Released.Set();
        Assert.Equal(new[] { "barrier" }, await fixture.ReceiveAsync(1));
        Assert.Equal(1, fixture.CreatedCount(peer));
    }

    [Fact]
    public async Task Delayed_ready_after_failed_creation_does_not_create_a_second_session()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-delayed-ready-after-failure");
        var hold = fixture.HoldCreation(peer, failAfterRelease: true);
        await fixture.AdmitAsync(peer, "initial-failing-packet");
        await hold.Entered.Task.WaitAsync(PacketOrderWait);

        hold.Released.Set();
        await hold.Failed.Task.WaitAsync(PacketOrderWait);
        await fixture.Socket.DisconnectStarted.Task.WaitAsync(PacketOrderWait);

        // No Disconnected event is sent: this Ready belongs to the failed connection and must
        // not clear its rejected creation.
        fixture.EmitReady(peer);
        await fixture.ConnectAsync(RoutingId.From("packet-order-delayed-ready-barrier"));

        Assert.Equal(1, fixture.CreatedCount(peer));
    }

    [Fact]
    public async Task First_packet_keeps_its_permit_while_connected_lifecycle_is_held()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-connected-gate");
        var hold = fixture.HoldConnected(peer);

        await fixture.AdmitAsync(peer, "first");
        await fixture.WaitCreatedAsync(peer);
        fixture.EmitReady(peer);
        await hold.Connected.Task.WaitAsync(PacketOrderWait);

        // AdmitAsync's unidentified sentinel wakes after dequeue, before the receive loop
        // returns its reservation for the missing routing id.
        await WaitUntilAsync(() => fixture.ApplicationJobQueue.GetStatus().PermitsInUse == 1);
        var capacity = fixture.ApplicationJobQueue.GetStatus();
        Assert.Equal(1UL, capacity.QueuedApplicationJobs);
        Assert.Equal(1UL, capacity.PermitsInUse);

        await hold.ReleaseCallbackAsync();
        Assert.Equal(new[] { "first" }, await fixture.ReceiveAsync(1));
        Assert.Equal(0UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Connection_ready_first_keeps_the_packet_permit_until_handler_start()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-ready-first-gate");
        var hold = fixture.HoldConnected(peer);
        var handler = fixture.HoldDispatch(peer);

        fixture.EmitReady(peer);
        await fixture.WaitCreatedAsync(peer);
        await hold.Connected.Task.WaitAsync(PacketOrderWait);
        await fixture.AdmitAsync(peer, "first");

        await WaitUntilAsync(() => fixture.ApplicationJobQueue.GetStatus().PermitsInUse == 1);
        var capacity = fixture.ApplicationJobQueue.GetStatus();
        Assert.Equal(1UL, capacity.QueuedApplicationJobs);
        Assert.Equal(1UL, capacity.PermitsInUse);

        await hold.ReleaseCallbackAsync();
        await handler.Entered.Task.WaitAsync(PacketOrderWait);
        Assert.Equal(0UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);
        await handler.ReleaseCallbackAsync();
        Assert.Equal(new[] { "first" }, await fixture.ReceiveAsync(1));
        Assert.Equal(0UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Closing_host_while_connected_lifecycle_is_held_returns_the_packet_permit()
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-close-connected-gate");
        var hold = fixture.HoldConnected(peer);

        await fixture.AdmitAsync(peer, "first");
        await fixture.WaitCreatedAsync(peer);
        fixture.EmitReady(peer);
        await hold.Connected.Task.WaitAsync(PacketOrderWait);
        await WaitUntilAsync(() => fixture.ApplicationJobQueue.GetStatus().PermitsInUse == 1);
        Assert.Equal(1UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);

        await fixture.ForceCloseNodeAsync().AsTask().WaitAsync(PacketOrderWait);
        await WaitUntilAsync(() => fixture.ApplicationJobQueue.GetStatus().PermitsInUse == 0);
        Assert.False(fixture.HasReceivedPacket);

        Assert.Equal(0UL, fixture.ApplicationJobQueue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Packets_without_a_session_leave_ingress_when_they_are_rejected(
        bool rejectionThrows
    )
    {
        await using var fixture = new PacketOrderFixture();
        var peer = RoutingId.From("packet-order-rejected");

        fixture.Runtime.DrainAdmission.BeginDrain(ZLinkDrainOwner.Shutdown);
        if (rejectionThrows)
            fixture.Socket.DisconnectFailure = new InvalidOperationException("disconnect failed");
        await fixture.AdmitAsync(peer, "rejected-1");
        await fixture.AdmitAsync(peer, "rejected-2");
        await fixture.DrainIngressAsync();
        fixture.Socket.DisconnectFailure = null;
        fixture.Runtime.DrainAdmission.Reset();

        await using (await fixture.HoldIngressAsync("packet-order-hold"))
        {
            await fixture.ConnectAsync(peer);
            await fixture.AdmitAsync(peer, "1");
            Assert.Equal(new[] { "1" }, await fixture.ReceiveAsync(1));
        }
    }

    private sealed class PacketOrderFixture : IAsyncDisposable
    {
        private readonly PacketOrderSessions _sessions = new();
        private readonly TestSocketMonitor _monitor = new();
        private readonly ServiceProvider _provider;
        private readonly ZLinkStreamNodeRuntime _node;
        private TaskCompletionSource? _admitted;
        private int _packets;

        internal PacketOrderFixture()
        {
            var registration = new ZLinkFrameworkRegistration();
            _provider = new ServiceCollection()
                .AddSingleton(registration)
                .AddSingleton(_sessions)
                .AddSingleton(_ => Runtime!)
                .BuildServiceProvider();
            Runtime = CreateRuntime(_provider, registration);
            Socket.BeforeRecvPacket = () =>
            {
                if (Socket.DequeuedPacketCount >= Volatile.Read(ref _packets))
                    Interlocked.Exchange(ref _admitted, null)?.TrySetResult();
                return true;
            };
            _node = new ZLinkStreamNodeRuntime(
                "packet-order",
                _provider,
                Socket,
                _monitor,
                typeof(PacketOrderSession),
                new ZLinkRuntimeTaskRunner(
                    Runtime.ErrorSink,
                    CancellationToken.None,
                    Runtime.ExecutionOwner
                ),
                "test",
                applicationJobQueue: ApplicationJobQueue
            );
            _node.Start();
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal TestStreamSocket Socket { get; } = new();
        internal ZLinkApplicationJobQueue ApplicationJobQueue { get; } =
            new(
                ZLinkApplicationJobQueueCapacityResolver.Resolve(
                    ZLinkApplicationJobQueueProfile.Balanced,
                    int.MaxValue,
                    1
                )
            );

        internal ValueTask ForceCloseNodeAsync() =>
            _node.DisposeAsync(new CancellationToken(canceled: true));

        internal bool HasReceivedPacket => _sessions.Received.Reader.TryPeek(out _);

        internal PacketOrderHold HoldDispatch(RoutingId peer) => _sessions.HoldDispatch(peer);

        // The reader admits one packet before it takes the next one, so the packet without a
        // peer behind this one marks the end of its admission.
        internal async Task AdmitAsync(RoutingId peer, string name)
        {
            var admitted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var header = ZLinkStreamProtocolDefaults.EncodeHeader(
                new(
                    ZlinkStreamMessageKind.Send,
                    ZlinkStreamCodec.Raw,
                    ZlinkStreamHeaderFlags.None,
                    null,
                    name,
                    ZlinkStreamMetadata.Empty
                )
            );
            Volatile.Write(ref _packets, _packets + 1);
            Volatile.Write(ref _admitted, admitted);
            Socket.EnqueuePacket(peer, header.Span, []);
            Socket.EnqueueUnidentifiedPacket(header.Span, []);
            await admitted.Task.WaitAsync(PacketOrderWait);
            _packets++;
        }

        internal async Task ConnectAsync(RoutingId peer)
        {
            EmitReady(peer);
            Assert.Equal(
                peer,
                await _sessions.Connected.Reader.ReadAsync().AsTask().WaitAsync(PacketOrderWait)
            );
        }

        internal async Task WaitConnectedAsync(RoutingId peer) =>
            Assert.Equal(
                peer,
                await _sessions.Connected.Reader.ReadAsync().AsTask().WaitAsync(PacketOrderWait)
            );

        internal void EmitReady(RoutingId peer) =>
            _monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    peer,
                    "tcp://local",
                    "remote",
                    1,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );

        internal void EmitDisconnected(RoutingId peer) =>
            _monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.Disconnected,
                    peer,
                    "tcp://local",
                    "remote",
                    0,
                    MonitorEventFlags.None
                )
            );

        internal int CreatedCount(RoutingId peer) => _sessions.CreatedCount(peer);

        internal Task WaitCreatedCountAsync(RoutingId peer, int count) =>
            WaitUntilAsync(() => _sessions.CreatedCount(peer) >= count);

        internal async Task WaitCreatedAsync(RoutingId peer)
        {
            while (
                await _sessions
                    .CreatedSessions.Reader.ReadAsync()
                    .AsTask()
                    .WaitAsync(PacketOrderWait) != peer
            ) { }
        }

        internal PacketOrderHold HoldCreation(RoutingId peer, bool failAfterRelease = false) =>
            _sessions.Hold(peer, () => { }, failAfterRelease);

        internal PacketOrderHold HoldConnected(RoutingId peer) => _sessions.HoldConnected(peer);

        internal PacketOrderHold HoldDisconnected(RoutingId peer) =>
            _sessions.HoldDisconnected(peer);

        // Session creation for this peer occupies the ingress queue until the hold is disposed.
        // The fixture's disposal releases a hold that this method fails to return.
        internal async Task<IAsyncDisposable> HoldIngressAsync(string name)
        {
            var peer = RoutingId.From(name);
            // Its own Ready event would hold the monitor queue too, so it follows the release.
            var hold = _sessions.Hold(peer, () => EmitReady(peer));
            await AdmitAsync(peer, "hold");
            await hold.Entered.Task.WaitAsync(PacketOrderWait);
            return hold;
        }

        // The queue starts this creation only after every packet admitted before it has left.
        internal async Task DrainIngressAsync()
        {
            var last = RoutingId.From("packet-order-drain");
            var closed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Socket.FrameSent = (routingId, _) =>
            {
                if (routingId == last)
                    closed.TrySetResult();
            };
            await AdmitAsync(last, "drain");
            await closed.Task.WaitAsync(PacketOrderWait);
        }

        internal async Task<string[]> ReceiveAsync(int count)
        {
            var received = new string[count];
            for (var index = 0; index < count; index++)
                received[index] = await _sessions
                    .Received.Reader.ReadAsync()
                    .AsTask()
                    .WaitAsync(PacketOrderWait);
            return received;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await _sessions.ReleaseHoldsAsync();
            }
            finally
            {
                await _node.DisposeAsync();
                await _provider.DisposeAsync();
                // No session creation can wait on a hold after the node's disposal.
                _sessions.Dispose();
            }
        }
    }

    private sealed class PacketOrderSessions : IDisposable
    {
        private readonly ConcurrentDictionary<RoutingId, PacketOrderHold> _holds = new();
        private readonly ConcurrentDictionary<RoutingId, PacketOrderHold> _dispatchHolds = new();
        private readonly ConcurrentDictionary<RoutingId, PacketOrderHold> _connectedHolds = new();
        private readonly ConcurrentDictionary<RoutingId, PacketOrderHold> _disconnectedHolds =
            new();
        private readonly ConcurrentDictionary<RoutingId, int> _created = new();

        internal Channel<RoutingId> Connected { get; } = Channel.CreateUnbounded<RoutingId>();
        internal Channel<RoutingId> CreatedSessions { get; } = Channel.CreateUnbounded<RoutingId>();
        internal Channel<string> Received { get; } = Channel.CreateUnbounded<string>();

        internal void RecordCreated(RoutingId peer)
        {
            _created.AddOrUpdate(peer, 1, (_, count) => count + 1);
            CreatedSessions.Writer.TryWrite(peer);
        }

        internal int CreatedCount(RoutingId peer) => _created.GetValueOrDefault(peer);

        internal PacketOrderHold Hold(
            RoutingId peer,
            Action released,
            bool failAfterRelease = false
        ) => _holds[peer] = new PacketOrderHold(released, failAfterRelease);

        internal PacketOrderHold HoldDispatch(RoutingId peer) =>
            _dispatchHolds[peer] = new PacketOrderHold(() => { });

        internal PacketOrderHold? DispatchHold(RoutingId peer) =>
            _dispatchHolds.GetValueOrDefault(peer);

        internal PacketOrderHold HoldConnected(RoutingId peer) =>
            _connectedHolds[peer] = new PacketOrderHold(() => { });

        internal PacketOrderHold HoldDisconnected(RoutingId peer) =>
            _disconnectedHolds[peer] = new PacketOrderHold(() => { });

        internal PacketOrderHold? DisconnectedHold(RoutingId peer)
        {
            if (!_disconnectedHolds.TryGetValue(peer, out var hold))
                return null;
            hold.Entered.TrySetResult();
            return hold;
        }

        internal PacketOrderHold? ConnectedHold(RoutingId peer)
        {
            if (!_connectedHolds.TryGetValue(peer, out var hold))
                return null;
            hold.Entered.TrySetResult();
            return hold;
        }

        internal PacketOrderHold? WaitHold(RoutingId peer)
        {
            if (!_holds.TryRemove(peer, out var hold))
                return null;
            hold.Entered.TrySetResult();
            Assert.True(hold.Released.Wait(PacketOrderHoldLimit));
            if (hold.FailAfterRelease)
            {
                hold.Failed.TrySetResult();
                throw new InvalidOperationException("The held session creation failed.");
            }
            return hold;
        }

        internal Task ReleaseHoldsAsync() =>
            Task.WhenAll(
                _holds
                    .Values.Concat(_dispatchHolds.Values)
                    .Where(hold => !hold.Released.IsSet)
                    .Select(hold => hold.DisposeAsync().AsTask())
                    .Concat(
                        _connectedHolds
                            .Values.Where(hold => !hold.Released.IsSet)
                            .Select(hold => hold.DisposeAsync().AsTask())
                    )
                    .Concat(
                        _disconnectedHolds
                            .Values.Where(hold => !hold.Released.IsSet)
                            .Select(hold => hold.DisposeAsync().AsTask())
                    )
            );

        public void Dispose()
        {
            foreach (var hold in _holds.Values.Concat(_dispatchHolds.Values))
                hold.Released.Dispose();
            foreach (var hold in _connectedHolds.Values)
                hold.Released.Dispose();
            foreach (var hold in _disconnectedHolds.Values)
                hold.Released.Dispose();
        }
    }

    private sealed class PacketOrderHold(Action released, bool failAfterRelease = false)
        : IAsyncDisposable
    {
        internal bool FailAfterRelease => failAfterRelease;
        internal TaskCompletionSource Failed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ManualResetEventSlim Released { get; } = new();
        private readonly TaskCompletionSource _releaseConnected = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal Task WaitConnectedAsync(CancellationToken cancellationToken) =>
            _releaseConnected.Task.WaitAsync(cancellationToken);

        internal async Task ReleaseCallbackAsync()
        {
            _releaseConnected.TrySetResult();
            await Connected.Task.WaitAsync(PacketOrderWait);
        }

        // A session that is still waiting for Ready would delay the node's disposal.
        public async ValueTask DisposeAsync()
        {
            Released.Set();
            _releaseConnected.TrySetResult();
            released();
            await Connected.Task.WaitAsync(PacketOrderWait);
        }
    }

    private sealed class PacketOrderSession : IZLinkSession
    {
        private readonly PacketOrderSessions _sessions;
        private readonly PacketOrderHold? _hold;

        public PacketOrderSession(IZLinkSessionContext context, PacketOrderSessions sessions)
        {
            Context = context;
            _sessions = sessions;
            sessions.RecordCreated(context.RoutingId!.Value);
            _hold = sessions.WaitHold(context.RoutingId!.Value);
        }

        public IZLinkSessionContext Context { get; }

        public async ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            var connectedHold = _sessions.ConnectedHold(Context.RoutingId!.Value);
            if (connectedHold is not null)
            {
                connectedHold.Connected.TrySetResult();
                await connectedHold.WaitConnectedAsync(cancellationToken);
            }
            else if (_hold is not null)
                _hold.Connected.TrySetResult();
            else
                _sessions.Connected.Writer.TryWrite(Context.RoutingId!.Value);
        }

        public async ValueTask OnDisconnectedAsync(CancellationToken cancellationToken)
        {
            var hold = _sessions.DisconnectedHold(Context.RoutingId!.Value);
            if (hold is null)
                return;
            hold.Connected.TrySetResult();
            await hold.WaitConnectedAsync(cancellationToken);
        }

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            if (_hold is not null)
                return;
            if (_sessions.DispatchHold(Context.RoutingId!.Value) is { } dispatchHold)
            {
                dispatchHold.Entered.TrySetResult();
                dispatchHold.Connected.TrySetResult();
                await dispatchHold.WaitConnectedAsync(cancellationToken);
            }
            _sessions.Received.Writer.TryWrite(dispatch.PacketName);
        }
    }
}
