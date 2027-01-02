using System.Net;
using System.Net.Sockets;

namespace Zlink.Framework.Tests;

// Reserves a port below the OS ephemeral range (Linux 32768..60999, Windows/macOS 49152..65535)
// and holds it in-process until disposed. Bind(0) and outbound connect() cannot claim ports in
// this range, and concurrent tests in the same process cannot pick the same reserved port.
internal sealed class TestPortReservation : IDisposable
{
    internal const int RangeStart = 20000;
    internal const int RangeEndExclusive = 32000;
    private const int RangeCount = RangeEndExclusive - RangeStart;

    private static readonly object Gate = new();
    private static readonly HashSet<int> ReservedPorts = [];
    private static int _nextOffset = (int)((uint)Environment.ProcessId * 131u % RangeCount);

    private int _disposed;

    private TestPortReservation(int port) => Port = port;

    public int Port { get; }

    public string TcpLoopbackEndpoint => $"tcp://127.0.0.1:{Port}";

    public string WsLoopbackEndpoint => $"ws://127.0.0.1:{Port}";

    public static TestPortReservation Acquire(IPAddress? bindAddress = null)
    {
        var address = bindAddress ?? IPAddress.Loopback;
        for (var attempt = 0; attempt < RangeCount; attempt++)
        {
            int candidate;
            lock (Gate)
            {
                candidate = RangeStart + _nextOffset;
                _nextOffset = (_nextOffset + 1) % RangeCount;
                if (!ReservedPorts.Add(candidate))
                    continue;
            }

            if (IsAvailable(address, candidate))
                return new TestPortReservation(candidate);

            lock (Gate)
                ReservedPorts.Remove(candidate);
        }

        throw new InvalidOperationException(
            $"No free test port was available in [{RangeStart}, {RangeEndExclusive}) on {address}."
        );
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        lock (Gate)
            ReservedPorts.Remove(Port);
    }

    private static bool IsAvailable(IPAddress address, int port)
    {
        using var probe = new TcpListener(address, port);
        probe.Server.ExclusiveAddressUse = true;
        try
        {
            probe.Start();
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }
}
