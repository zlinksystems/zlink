using System.Net.Sockets;

namespace Zlink.Framework.Locations.Etcd;

internal sealed class EtcdConnection : NetworkStream
{
    private readonly Action<bool> onClosed;
    private readonly ITimer timer;
    private readonly TimeProvider clock;
    private readonly CancellationTokenRegistration shutdown;
    private readonly HashSet<int> streams = [];
    private long due;
    private long lastReceived;
    private long PingDue => lastReceived + 10 * clock.TimestampFrequency;
    private EtcdHttp2Stream? ready;

    private enum Probe
    {
        None,
        Queued,
        Sent,
    }

    private Probe probe;
    internal bool Closed => !CanRead;

    internal EtcdConnection(
        Socket socket,
        CancellationToken token,
        Action<bool> onClosed,
        TimeProvider? timeProvider = null
    )
        : base(socket, true)
    {
        this.onClosed = onClosed;
        clock = timeProvider ?? TimeProvider.System;
        timer = clock.CreateTimer(
            static owner => ((EtcdConnection)owner!).Tick(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan
        );
        Schedule(clock.GetTimestamp() + 13 * clock.TimestampFrequency);
        shutdown = token.UnsafeRegister(static owner => ((EtcdConnection)owner!).Dispose(), this);
    }

    private void Schedule(long deadline)
    {
        due = deadline;
        var remaining = deadline - clock.GetTimestamp();
        timer.Change(
            TimeSpan.FromMilliseconds(
                Math.Max(0, Math.Ceiling(remaining * 1000d / clock.TimestampFrequency))
            ),
            Timeout.InfiniteTimeSpan
        );
    }

    internal void Received()
    {
        lock (streams)
        {
            lastReceived = clock.GetTimestamp();
            if (probe == Probe.Queued)
            {
                probe = Probe.None;
                ScheduleIdle();
            }
        }
    }

    internal void Ready(EtcdHttp2Stream stream)
    {
        lock (streams)
        {
            if (ready is not null || Closed)
                return;
            ready = stream;
            ScheduleIdle();
        }
    }

    private void ScheduleIdle()
    {
        if (streams.Count == 0 && probe == Probe.Queued)
            probe = Probe.None;
        if (probe != Probe.None || ready is null || Closed)
            return;
        if (streams.Count == 0)
        {
            timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return;
        }
        var now = clock.GetTimestamp();
        if (now >= PingDue)
            BeginPing(now);
        else
            Schedule(PingDue);
    }

    private void BeginPing(long start)
    {
        probe = Probe.Queued;
        Schedule(start + 3 * clock.TimestampFrequency);
    }

    internal void SetStreamActive(int id, bool open)
    {
        lock (streams)
        {
            if (
                open
                    ? streams.Add(id) && streams.Count == 1
                    : streams.Remove(id) && streams.Count == 0
            )
                ScheduleIdle();
        }
    }

    internal void Drain(int last)
    {
        lock (streams)
        {
            streams.RemoveWhere(id => id > last);
            ScheduleIdle();
        }
    }

    internal bool TryAcknowledge()
    {
        lock (streams)
        {
            if (probe != Probe.Sent)
                return false;
            probe = Probe.None;
            ScheduleIdle();
            return true;
        }
    }

    // A complete frame boundary permits transmission, never an extension of the deadline.
    internal bool TrySendPing()
    {
        lock (streams)
        {
            if (Closed || probe != Probe.Queued)
                return false;
            probe = Probe.Sent;
            return true;
        }
    }

    private void Tick()
    {
        EtcdHttp2Stream stream;
        lock (streams)
        {
            if (Closed)
                return;
            var now = clock.GetTimestamp();
            if (now < due)
            {
                Schedule(due);
                return;
            }
            if (ready is null || probe != Probe.None)
            {
                Dispose();
                return;
            }
            if (streams.Count == 0)
                return;
            if (due < PingDue)
            {
                Schedule(PingDue);
                return;
            }
            BeginPing(now);
            stream = ready;
        }
        _ = stream.PingAsync();
    }

    protected override void Dispose(bool disposing)
    {
        bool idle;
        lock (streams)
        {
            if (!disposing || Closed)
            {
                base.Dispose(disposing);
                return;
            }
            base.Dispose(true);
            timer.Dispose();
            shutdown.Unregister();
            idle = ready is not null && streams.Count == 0 && probe == Probe.None;
        }
        onClosed(idle);
    }
}
