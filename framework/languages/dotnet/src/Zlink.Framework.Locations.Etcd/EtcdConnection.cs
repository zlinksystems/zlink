using System.Diagnostics;
using System.Net.Sockets;

namespace Zlink.Framework.Locations.Etcd;

internal sealed class EtcdConnection : NetworkStream
{
    private readonly Action reconnect;
    private readonly Timer timer;
    private readonly CancellationTokenRegistration shutdown;
    private readonly HashSet<int> streams = [];
    private long due;
    private long lastReceived;
    private long PingDue => lastReceived + 10 * Stopwatch.Frequency;
    private EtcdHttp2Stream? ready;

    private enum Probe
    {
        None,
        Queued,
        Sent,
    }

    private Probe probe;
    internal bool Closed => !CanRead;

    internal EtcdConnection(Socket socket, CancellationToken token, Action reconnect)
        : base(socket, true)
    {
        this.reconnect = reconnect;
        timer = new Timer(
            static owner => ((EtcdConnection)owner!).Tick(),
            this,
            Timeout.Infinite,
            Timeout.Infinite
        );
        Schedule(Stopwatch.GetTimestamp() + 13 * Stopwatch.Frequency);
        shutdown = token.UnsafeRegister(static owner => ((EtcdConnection)owner!).Dispose(), this);
    }

    private void Schedule(long deadline)
    {
        due = deadline;
        var remaining = deadline - Stopwatch.GetTimestamp();
        timer.Change(
            remaining <= 0 ? 0 : (long)Math.Ceiling(remaining * 1000d / Stopwatch.Frequency),
            Timeout.Infinite
        );
    }

    internal void Received()
    {
        lock (streams)
        {
            lastReceived = Stopwatch.GetTimestamp();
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
            timer.Change(Timeout.Infinite, Timeout.Infinite);
            return;
        }
        var now = Stopwatch.GetTimestamp();
        if (now >= PingDue)
            BeginPing(now);
        else
            Schedule(PingDue);
    }

    private void BeginPing(long start)
    {
        probe = Probe.Queued;
        Schedule(start + 3 * Stopwatch.Frequency);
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
            if (Stopwatch.GetTimestamp() < due)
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
            BeginPing(due);
            stream = ready;
        }
        _ = stream.PingAsync();
    }

    protected override void Dispose(bool disposing)
    {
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
        }
        reconnect();
    }
}
