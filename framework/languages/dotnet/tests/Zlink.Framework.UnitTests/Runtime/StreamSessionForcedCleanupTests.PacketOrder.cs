using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;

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

        Assert.Null(await table.TryGetOrQueuePacketAsync(peer));
        await using var session = await table.GetOrCreateAsync(peer, CancellationToken.None);
        await using var otherSession = await table.GetOrCreateAsync(other, CancellationToken.None);
        Assert.NotNull(session);
        Assert.NotNull(otherSession);

        Assert.Null(await table.TryGetOrQueuePacketAsync(peer));
        Assert.Same(otherSession, await table.TryGetOrQueuePacketAsync(other));
        await table.CompleteQueuedPacketAsync(peer);
        Assert.Null(await table.TryGetOrQueuePacketAsync(peer));
        await table.CompleteQueuedPacketAsync(peer);
        await table.CompleteQueuedPacketAsync(peer);
        Assert.Same(session, await table.TryGetOrQueuePacketAsync(peer));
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
                "test"
            );
            _node.Start();
        }

        internal ZLinkFrameworkRuntime Runtime { get; }
        internal TestStreamSocket Socket { get; } = new();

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

        private void EmitReady(RoutingId peer) =>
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

        internal Channel<RoutingId> Connected { get; } = Channel.CreateUnbounded<RoutingId>();
        internal Channel<string> Received { get; } = Channel.CreateUnbounded<string>();

        internal PacketOrderHold Hold(RoutingId peer, Action released) =>
            _holds[peer] = new PacketOrderHold(released);

        internal PacketOrderHold? WaitHold(RoutingId peer)
        {
            if (!_holds.TryGetValue(peer, out var hold))
                return null;
            hold.Entered.TrySetResult();
            Assert.True(hold.Released.Wait(PacketOrderHoldLimit));
            return hold;
        }

        internal Task ReleaseHoldsAsync() =>
            Task.WhenAll(
                _holds
                    .Values.Where(hold => !hold.Released.IsSet)
                    .Select(hold => hold.DisposeAsync().AsTask())
            );

        public void Dispose()
        {
            foreach (var hold in _holds.Values)
                hold.Released.Dispose();
        }
    }

    private sealed class PacketOrderHold(Action released) : IAsyncDisposable
    {
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal ManualResetEventSlim Released { get; } = new();

        // A session that is still waiting for Ready would delay the node's disposal.
        public async ValueTask DisposeAsync()
        {
            Released.Set();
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
            _hold = sessions.WaitHold(context.RoutingId!.Value);
        }

        public IZLinkSessionContext Context { get; }

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            if (_hold is not null)
                _hold.Connected.TrySetResult();
            else
                _sessions.Connected.Writer.TryWrite(Context.RoutingId!.Value);
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken cancellationToken
        )
        {
            if (_hold is null)
                _sessions.Received.Writer.TryWrite(dispatch.PacketName);
            return ValueTask.CompletedTask;
        }
    }
}
