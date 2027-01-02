using System.Net;
using System.Net.Sockets;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class TestPortReservationTests
{
    [Fact]
    public void Acquire_returns_unique_non_ephemeral_ports_while_held()
    {
        const int count = 32;
        var reservations = new TestPortReservation[count];
        try
        {
            Parallel.For(0, count, i => reservations[i] = TestPortReservation.Acquire());
            var ports = reservations.Select(static r => r.Port).ToArray();
            Assert.Equal(count, ports.Distinct().Count());
            Assert.All(
                ports,
                static port =>
                    Assert.InRange(
                        port,
                        TestPortReservation.RangeStart,
                        TestPortReservation.RangeEndExclusive - 1
                    )
            );
        }
        finally
        {
            foreach (var reservation in reservations)
                reservation?.Dispose();
        }
    }

    [Fact]
    public void Acquire_skips_ports_already_bound_and_advances_past_disposed_ports()
    {
        int firstPort;
        using (var first = TestPortReservation.Acquire())
        {
            firstPort = first.Port;
            using var bound = new TcpListener(IPAddress.Loopback, firstPort);
            bound.Server.ExclusiveAddressUse = true;
            bound.Start();
        }

        using var second = TestPortReservation.Acquire();
        Assert.NotEqual(firstPort, second.Port);
    }
}
