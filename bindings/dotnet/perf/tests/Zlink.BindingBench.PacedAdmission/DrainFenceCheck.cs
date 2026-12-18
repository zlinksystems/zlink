// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics;
using Systems.Zlink;
using static PerfRunner;

internal static class DrainFenceCheck
{
    internal static async Task<int> Run(string pattern, bool injectDelay)
    {
        const int size = 64;
        const int clients = 2;
        bool routed = pattern.StartsWith("ROUTER_ROUTER", StringComparison.Ordinal);
        bool reqRep = pattern.EndsWith("_REQREP", StringComparison.Ordinal);
        using var context = Zlink.CreateContext();
        using var server = context.CreateRouterSocket();
        server.SetRoutingId(RoutingId.From("SERVER"u8));
        server.Options.Linger = TimeSpan.Zero;
        server.Bind("tcp://127.0.0.1:*");

        var activeRoutes = new HashSet<RoutingId>();
        var fencedRoutes = new HashSet<RoutingId>();
        var pacedRoutes = new HashSet<RoutingId>();
        int lateActive = 0;
        int fenceCount = 0;
        int pacedAdmission = 0;
        bool pacedBeforeFences = false;
        bool delayed = false;
        using var stop = new CancellationTokenSource();
        Task receiver = Task.Factory.StartNew(() =>
        {
            using var received = Received.Create();
            var activeClock = new Stopwatch();
            while (!stop.IsCancellationRequested)
            {
                if (injectDelay && !delayed && activeClock.ElapsedMilliseconds >= 800)
                {
                    delayed = true;
                    Thread.Sleep(900);
                }
                if (!server.Recv(received, RecvFlags.DontWait))
                {
                    Thread.Yield();
                    continue;
                }

                RoutingId route = received.RoutingId!.Value;
                if (!PerfShared.TryDecodeMetricHeader(received.FirstPart().AsReadOnlySpan(),
                        out PerfMetricHeader header))
                    throw new InvalidOperationException("Invalid measurement header.");
                switch (header.Phase)
                {
                    case 1:
                        if (!activeClock.IsRunning)
                            activeClock.Start();
                        activeRoutes.Add(route);
                        if (Volatile.Read(ref pacedAdmission) != 0)
                            lateActive++;
                        break;
                    case 4:
                        fenceCount++;
                        fencedRoutes.Add(route);
                        break;
                    case 3:
                        pacedBeforeFences |= fencedRoutes.Count != clients;
                        pacedRoutes.Add(route);
                        if (!reqRep)
                            Volatile.Write(ref pacedAdmission, 1);
                        break;
                }

                if (reqRep)
                {
                    var reply = received.Reply().Message(received.FirstPart());
                    if (received.Parts.Count == 2)
                        reply.Message(received.Parts[1]);
                    reply.Submit();
                }
                else
                {
                    var echo = received.Send().Message(received.FirstPart());
                    if (received.Parts.Count == 2)
                        echo.Message(received.Parts[1]);
                    echo.Submit();
                }
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        var options = PerfOptions.CreateMulti(PerfExecutionKind.MultiClient,
            pattern, "tcp", size, server.Options.LastEndpoint, "") with
        {
            Clients = clients,
            DurationSeconds = 1,
        };
        using var stopCommand = new StringReader("STOP\n");
        TextReader originalInput = Console.In;
        Console.SetIn(stopCommand);
        int result;
        try
        {
            result = reqRep
                ? await PerfMultiSocketReqRep.RunClientAsync(options, routed, phase =>
                {
                    if (phase == PerfPhase.Active)
                        Thread.Sleep(1);
                    if (phase == PerfPhase.Latency)
                        Volatile.Write(ref pacedAdmission, 1);
                })
                : routed ? await PerfMultiRouterRouterClient.Run(options)
                    : await PerfMultiDealerRouterClient.Run(options);
        }
        finally
        {
            Console.SetIn(originalInput);
            stop.Cancel();
            await receiver;
        }

        Console.WriteLine($"{pattern} delay={delayed} paced_routes={pacedRoutes.Count}"
            + $" late_active={lateActive} fence_requests={fenceCount}"
            + $" fence_routes={fencedRoutes.Count} paced_before_fences={pacedBeforeFences}");
        return result == 0 && delayed == injectDelay && pacedRoutes.Count == clients
            && lateActive == 0 && !pacedBeforeFences && fenceCount == clients
            && activeRoutes.SetEquals(fencedRoutes) && pacedRoutes.SetEquals(fencedRoutes) ? 0 : 1;
    }
}
