// SPDX-License-Identifier: MPL-2.0

using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using Systems.Zlink;
using static PerfRunner;

internal static class RelayBurstCheck
{
    private static void AssertTrue(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException(message);
    }

    internal static void Run()
    {
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var server = context.CreateRouterSocket();
        using var blocked = context.CreateDealerSocket();
        using var burst = context.CreateDealerSocket();
        using var poller = new PollManager();
        using var received = Received.Create();
        using var echoed = Received.Create();

        const string endpoint = "inproc://perf-dotnet-routed-relay-burst";
        server.Options.Linger = TimeSpan.Zero;
        server.Options.SendHighWaterMark = 1;
        server.Options.ReceiveHighWaterMark = 64 * 1024;
        server.Options.ReceiveTimeout = TimeSpan.FromSeconds(2);
        server.Options.Mandatory = true;

        blocked.Options.Linger = TimeSpan.Zero;
        blocked.Options.ReceiveHighWaterMark = 1;
        blocked.Options.SendHighWaterMark = 64 * 1024;
        blocked.Options.ReceiveTimeout = TimeSpan.FromSeconds(2);
        blocked.SetRoutingId(RoutingId.From("blocked-peer"u8));

        burst.Options.Linger = TimeSpan.Zero;
        burst.Options.ReceiveHighWaterMark = 64 * 1024;
        burst.Options.SendHighWaterMark = 64 * 1024;
        burst.Options.ReceiveTimeout = TimeSpan.FromSeconds(2);
        burst.SetRoutingId(RoutingId.From("burst-peer"u8));

        server.Bind(endpoint);
        blocked.Connect(endpoint);
        burst.Connect(endpoint);

        var sockets = new[] { (ISocket)server };
        var masks = new[] { PollEventFlags.PollIn | PollEventFlags.PollCompletion };
        var pending = new List<Task>();
        bool reservationFull = false;

        for (int i = 0; i < 4; i++)
        {
            using Message payload = Message.From(Encoding.UTF8.GetBytes($"b{i}"));
            using Message tail = Message.Allocate(0);
            blocked.Send().Message(payload).Message(tail).Submit();
        }
        AssertTrue(PollSocketEvents(poller, sockets, masks, 1000) > 0, "blocked requests ready");
        AssertTrue(PerfMultiRoutedRelayServer.DrainRecvBurst(
            server, received, pending, ref reservationFull, static () => false),
            "initial blocked requests should drain");
        AssertTrue(pending.Count > 0, "blocked reply must wait for WRITABLE");
        AssertTrue(!reservationFull, "blocked reply should hold a wait token");

        int burstTotal = MaxBurstPerSender + 5;
        for (int i = 0; i < burstTotal; i++)
        {
            using Message payload = Message.From(Encoding.UTF8.GetBytes($"q{i}"));
            using Message tail = Message.Allocate(0);
            burst.Send().Message(payload).Message(tail).Submit();
        }
        AssertTrue(PollSocketEvents(poller, sockets, masks, 1000) > 0, "burst requests ready");

        // Must yield after MaxBurstPerSender without draining the entire queue.
        bool drained = PerfMultiRoutedRelayServer.DrainRecvBurst(
            server, received, pending, ref reservationFull, static () => false);
        AssertTrue(!drained, "relay recv burst must yield at MaxBurstPerSender");
        AssertTrue(pending.Count > 0, "pending blocked reply must remain tracked until completion poll");

        int receivedBlocked = 0;
        for (int turn = 0; turn < 16 && receivedBlocked < 4; turn++)
        {
            while (blocked.Recv(echoed, RecvFlags.DontWait))
                receivedBlocked++;
            if (receivedBlocked == 4)
                break;
            PollSocketEvents(poller, sockets, masks, 1000);
            for (int i = pending.Count - 1; i >= 0; --i)
            {
                if (!pending[i].IsCompleted)
                    continue;
                pending[i].GetAwaiter().GetResult();
                pending[i] = pending[^1];
                pending.RemoveAt(pending.Count - 1);
            }
        }
        AssertTrue(receivedBlocked == 4, "all blocked replies must be delivered after yield");
        AssertTrue(pending.Count == 0, "no pending replies may remain after WRITABLE drain");

        AssertTrue(PerfMultiRoutedRelayServer.DrainRecvBurst(
            server, received, pending, ref reservationFull, static () => false),
            "remaining burst requests should drain on the next turn");
    }
}
