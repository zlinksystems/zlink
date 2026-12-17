// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics;
using System.Globalization;
using Systems.Zlink;
using static PerfRunner;

internal static class PubSubReceiveCheck
{
    internal static async Task Run(bool withSample)
    {
        using var context = Zlink.CreateContext();
        using var publisher = context.CreatePubSocket();
        publisher.Bind("tcp://127.0.0.1:*");
        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            ArgumentList = { typeof(PerfRunner).Assembly.Location, "--multi-client",
                "PUBSUB", "tcp", "64", "--endpoint", publisher.Options.LastEndpoint }
        };
        start.Environment["PERF_MULTI_DURATION_SECONDS"] = "1";
        start.Environment["PERF_MULTI_LATENCY_DURATION_SECONDS"] = "1";
        start.Environment["PERF_MULTI_CLIENTS"] = "1";
        start.Environment["PERF_PART_COUNT"] = "2";
        using var client = Process.Start(start)!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var lines = new List<string>();
        try
        {
            while (await client.StandardOutput.ReadLineAsync(timeout.Token) is string line)
            {
                lines.Add(line);
                if (line == "CLIENT_READY,64")
                {
                    client.StandardInput.WriteLine("START,64");
                    await Task.Delay(200);
                    for (ulong seq = 1; seq <= 32; seq++)
                        Publish(PerfPhase.Active, seq, PerfShared.EpochNs());
                    client.StandardInput.WriteLine("PHASE_DONE,64,1");
                }
                else if (line.StartsWith("PHASE_DRAINED,64,"))
                {
                    Publish(PerfPhase.Warmup, 33, PerfShared.EpochNs());
                    if (withSample)
                    {
                        await Task.Delay(600);
                        Publish(PerfPhase.Latency, 34, PerfShared.EpochNs() - 50_000_000);
                        Publish(PerfPhase.Latency, 0, 0);
                    }
                    client.StandardInput.WriteLine("PHASE_DONE,64,3");
                }
            }
            await client.WaitForExitAsync(timeout.Token);
            if (client.ExitCode != 0 || !lines.Contains($"PHASE_COMPLETE,64,{(withSample ? 1 : 0)}")
                || !lines.Any(line => line.StartsWith("RESULT,dotnet,PUBSUB,tcp,64,throughput,")))
                throw new InvalidOperationException(string.Join(Environment.NewLine, lines));
            foreach (string metric in new[] { "latency", "latency_p95", "latency_p99" })
            {
                string prefix = $"RESULT,dotnet,PUBSUB,tcp,64,{metric},";
                string value = lines.Single(line => line.StartsWith(prefix))[prefix.Length..];
                if (withSample ? !(double.Parse(value, CultureInfo.InvariantCulture) >= 50)
                    : value != "invalid:no_latency_samples")
                    throw new InvalidOperationException(string.Join(Environment.NewLine, lines));
            }
            Console.WriteLine($"PASS PUBSUB drain with {(withSample ? "marker" : "idle and no samples")}");
        }
        finally
        {
            if (!client.HasExited)
                client.Kill();
        }

        void Publish(PerfPhase phase, ulong seq, ulong sentAt)
        {
            using var payload = Message.Allocate(seq == 0 ? PerfShared.PerfMetricHeaderSize : 64);
            StampMetricHeader(payload.AsSpan(), 1, phase, 64, seq, sentAt);
            using var tail = Message.Allocate(0);
            publisher.Publish("bench").Message(payload).Message(tail).Submit();
        }
    }
}
