using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Xunit;

namespace Systems.Zlink.Tests;

/// <summary>
/// The lists passed to <see cref="ZlinkPoll"/> are application code. Their indexers may
/// poll other sources on the same thread before the outer poll reaches Core.
/// </summary>
public sealed class PollReentrancyTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(8)]
    public void socket_indexer_that_polls_keeps_the_outer_result(int innerCount)
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var sockets = new SocketSet();
        IZlinkSocket[] idle = sockets.OtherIdle[..innerCount];
        int inner = -1;
        var list = new CallbackList<IZlinkSocket>(
            [sockets.Ready, sockets.Idle],
            index =>
            {
                if (index == 1)
                    inner = ZlinkPoll.Poll(idle, 0);
            });

        Assert.Equal(1, ZlinkPoll.Poll(list, 0));
        Assert.Equal(0, inner);

        var revents = new PollEventFlags[2];
        Assert.Equal(1, ZlinkPoll.Poll(list,
            [PollEventFlags.PollIn, PollEventFlags.PollIn], revents, 0));
        Assert.Equal(new[] { PollEventFlags.PollIn, PollEventFlags.None },
            revents);
    }

    [Fact]
    public void event_indexer_that_polls_keeps_the_outer_result()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var sockets = new SocketSet();
        IZlinkSocket[] idle = [sockets.OtherIdle[0]];
        var innerRevents = new PollEventFlags[1];
        int inner = -1;
        var events = new CallbackList<PollEventFlags>(
            [PollEventFlags.PollIn, PollEventFlags.PollIn],
            index =>
            {
                if (index == 1)
                    inner = ZlinkPoll.Poll(idle, [PollEventFlags.PollIn],
                        innerRevents, 0);
            });
        var revents = new PollEventFlags[2];

        Assert.Equal(1, ZlinkPoll.Poll([sockets.Ready, sockets.Idle], events,
            revents, 0));

        Assert.Equal(new[] { PollEventFlags.PollIn, PollEventFlags.None },
            revents);
        Assert.Equal(0, inner);
        Assert.Equal(new[] { PollEventFlags.None }, innerRevents);
    }

    [Fact]
    public void monitor_indexer_that_polls_keeps_the_outer_result()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var sockets = new SocketSet();
        using ISocketMonitor ready = sockets.OpenReadyMonitor();
        using ISocketMonitor idle = sockets.Idle.MonitorOpen(
            SocketEvent.ConnectionReady);
        using ISocketMonitor otherIdle = sockets.OtherIdle[0].MonitorOpen(
            SocketEvent.ConnectionReady);
        ISocketMonitor[] idleOnly = [otherIdle];
        IZlinkSocket[] idleSocket = [sockets.OtherIdle[0]];
        int innerMonitors = -1;
        int innerSockets = -1;
        var list = new CallbackList<ISocketMonitor>([ready, idle], index =>
        {
            if (index != 1)
                return;
            innerMonitors = ZlinkPoll.Poll(idleOnly, 0);
            innerSockets = ZlinkPoll.Poll(idleSocket, 0);
        });
        var revents = new PollEventFlags[2];

        Assert.Equal(1, ZlinkPoll.Poll(list,
            [PollEventFlags.PollIn, PollEventFlags.PollIn], revents, 0));

        Assert.Equal(new[] { PollEventFlags.PollIn, PollEventFlags.None },
            revents);
        Assert.Equal(1, ZlinkPoll.Poll(list, 0));
        Assert.Equal(0, innerMonitors);
        Assert.Equal(0, innerSockets);
    }

    [Fact]
    public void poll_allocates_nothing_after_warmup_or_a_failed_call()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var sockets = new SocketSet();
        using ISocketMonitor monitor = sockets.OpenReadyMonitor();
        IZlinkSocket[] socketList = [sockets.Ready, sockets.Idle];
        ISocketMonitor[] monitorList = [monitor];
        PollEventFlags[] events = [PollEventFlags.PollIn, PollEventFlags.PollIn];
        var revents = new PollEventFlags[2];
        var failing = new CallbackList<IZlinkSocket>(socketList, index =>
        {
            if (index == 1)
                throw new InvalidOperationException("indexer");
        });

        for (int i = 0; i < 100; i++)
            PollAll();
        Assert.Equal(0, MeasurePollAll());

        Assert.Throws<InvalidOperationException>(() => ZlinkPoll.Poll(failing, 0));
        Assert.Equal(0, MeasurePollAll());

        long MeasurePollAll()
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            int ready = PollAll();
            long after = GC.GetAllocatedBytesForCurrentThread();
            Assert.Equal(4, ready);
            return after - before;
        }

        int PollAll() => ZlinkPoll.Poll(socketList, 0)
            + ZlinkPoll.Poll(socketList, events, revents, 0)
            + ZlinkPoll.Poll(monitorList, 0)
            + ZlinkPoll.Poll(monitorList, events, revents, 0);
    }

    /// <summary>
    /// One socket with a message to read and others that are never connected.
    /// </summary>
    private sealed class SocketSet : IDisposable
    {
        private readonly IContext _context = Zlink.CreateContext();
        private readonly IPairSocket _sender;
        private readonly IPairSocket _monitored;
        private readonly IPairSocket _monitoredPeer;

        internal SocketSet()
        {
            _sender = _context.CreatePairSocket();
            Ready = _context.CreatePairSocket();
            Idle = _context.CreatePairSocket();
            OtherIdle = Enumerable.Range(0, 8)
                .Select(_ => _context.CreatePairSocket()).ToArray();
            _monitored = _context.CreatePairSocket();
            _monitoredPeer = _context.CreatePairSocket();
            string endpoint = CoreTestSupport.NewEndpoint("inproc",
                "poll-reentrancy");
            _sender.Bind(endpoint);
            Ready.Connect(endpoint);
            CoreTestSupport.SendWithRetry(_sender, "ready"u8, 2000);
            Assert.Equal(1, ZlinkPoll.Poll([Ready], 2000));
        }

        internal IPairSocket Ready { get; }
        internal IPairSocket Idle { get; }
        internal IPairSocket[] OtherIdle { get; }

        /// <summary>A monitor whose connection event has not been read.</summary>
        internal ISocketMonitor OpenReadyMonitor()
        {
            string endpoint = CoreTestSupport.NewEndpoint("tcp",
                "poll-reentrancy-monitor");
            ISocketMonitor monitor = _monitored.MonitorOpen(
                SocketEvent.ConnectionReady);
            _monitoredPeer.Bind(endpoint);
            _monitored.Connect(endpoint);
            Assert.Equal(1, ZlinkPoll.Poll([monitor], 3000));
            return monitor;
        }

        public void Dispose()
        {
            _sender.Dispose();
            Ready.Dispose();
            Idle.Dispose();
            foreach (IPairSocket socket in OtherIdle)
                socket.Dispose();
            _monitored.Dispose();
            _monitoredPeer.Dispose();
            _context.Dispose();
        }
    }

    private sealed class CallbackList<T>(T[] items, Action<int> beforeRead)
        : IReadOnlyList<T>
    {
        public int Count => items.Length;

        public T this[int index]
        {
            get
            {
                beforeRead(index);
                return items[index];
            }
        }

        public IEnumerator<T> GetEnumerator() =>
            ((IEnumerable<T>)items).GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
