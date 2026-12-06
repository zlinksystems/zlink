using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Systems.Zlink;
using WithGrpcBench.Client;
using Zlink.Framework.Runtime.Messaging;

// L2Micro: per-send header cost of the .NET ladder levels (header only; the payload part is identical).
//   dotnet run -c Release -- verify   byte-equality of L2P against the L2 original
//   dotnet run -c Release -- bench    BenchmarkDotNet MemoryDiagnoser run
if (args.Length > 0 && args[0] == "verify")
    return Verify.Run();
BenchmarkSwitcher.FromAssembly(typeof(HeaderBench).Assembly).Run(args.Skip(1).ToArray());
return 0;

sealed class FixedClock(DateTimeOffset now) : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => now;
}

public static class RawEnvelopeHeadersLocal
{
    public static readonly byte[] Command = System.Text.Encoding.UTF8.GetBytes(
        "{\"kind\":3,\"channelName\":\"bench\",\"messageName\":\"BenchPayload\",\"contentType\":\"application/x-protobuf\",\"correlationId\":null,\"deadline\":null,\"topic\":null,\"errorCode\":null,\"errorMessage\":null,\"source\":null}");
    public static readonly byte[] Request = System.Text.Encoding.UTF8.GetBytes(
        "{\"kind\":1,\"channelName\":\"bench\",\"messageName\":\"BenchPayload\",\"contentType\":\"application/x-protobuf\",\"correlationId\":null,\"deadline\":null,\"topic\":null,\"errorCode\":null,\"errorMessage\":null,\"source\":null}");
}

[MemoryDiagnoser]
[SimpleJob(warmupCount: 3, iterationCount: 10)]
public class HeaderBench
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);
    private static readonly ZLinkEnvelopeCodec.PreparedEncoding CmdEnc = new();
    private static readonly ZLinkEnvelopeCodec.PreparedEncoding ReqEnc = new();

    [Benchmark] public void L1_Command() => Message.From(RawEnvelopeHeadersLocal.Command).Dispose();
    [Benchmark] public void L1_Request() => Message.From(RawEnvelopeHeadersLocal.Request).Dispose();

    [Benchmark]
    public void L2_Command()
    {
        var h = ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, ZLinkMessageKind.Command, "bench", "BenchPayload", null);
        ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf").Dispose();
    }

    [Benchmark]
    public void L2_Request()
    {
        var h = ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, ZLinkMessageKind.Request, "bench", "BenchPayload", Timeout);
        ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf").Dispose();
    }

    // Attribution only: existing PreparedEncoding reuse inside the codec, nothing else changed.
    [Benchmark]
    public void L2_Request_PreparedEncoding()
    {
        var h = ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, ZLinkMessageKind.Request, "bench", "BenchPayload", Timeout, encoding: ReqEnc);
        ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf").Dispose();
    }

    [Benchmark] public void L2P_Command() => L2PreparedHeaders.Command().Dispose();
    [Benchmark] public void L2P_Request() => L2PreparedHeaders.Request(TimeProvider.System, Timeout).Dispose();
}

static class Verify
{
    public static int Run()
    {
        var fail = 0;
        long checks = 0;
        // Command.
        {
            var h = ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, ZLinkMessageKind.Command, "bench", "BenchPayload", null);
            using var expected = ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf");
            using var actual = L2PreparedHeaders.Command();
            checks++;
            if (!expected.AsSpan().SequenceEqual(actual.AsSpan())) { Console.WriteLine("FAIL command bytes"); fail++; }
            Console.WriteLine("command header bytes=" + Convert.ToHexString(actual.AsSpan()));
        }
        // Request: clock values with 0..7 fraction digits, several offsets of the counter.
        var baseTime = new DateTimeOffset(2026, 12, 7, 14, 5, 9, TimeSpan.Zero);
        long[] fractions = [0, 1, 10, 100, 1000, 12340, 123400, 1234567, 9999999, 5000000, 5, 7000000];
        TimeSpan[] timeouts = [TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(1500), TimeSpan.FromTicks(1), TimeSpan.FromSeconds(1)];
        foreach (var fraction in fractions)
        foreach (var timeout in timeouts)
        {
            var now = baseTime.AddTicks(fraction);
            var clock = new FixedClock(now);
            // Use the same correlation for both: take original first, then L2P, compare after
            // rebuilding the original with L2P's correlation id.
            for (var i = 0; i < 300; i++)
            {
                using var actual = L2PreparedHeaders.Request(clock, timeout);
                var decoded = ZLinkEnvelopeCodec.DecodeHeader(actual);
                var h = ZLinkClientCallCodec.CreateEnvelope(clock, ZLinkMessageKind.Request, "bench", "BenchPayload", timeout);
                h = h with { CorrelationId = decoded.CorrelationId };
                using var expected = ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf");
                checks++;
                if (!expected.AsSpan().SequenceEqual(actual.AsSpan()))
                {
                    Console.WriteLine($"FAIL request fraction={fraction} timeout={timeout} corr={decoded.CorrelationId}");
                    if (fail == 0) Console.WriteLine("exp=" + System.Text.Encoding.UTF8.GetString(expected.AsSpan()) + "act=" + System.Text.Encoding.UTF8.GetString(actual.AsSpan()));
                    fail++;
                }
            }
        }
        // Counter wraps through hex digit-count boundaries.
        for (var i = 0; i < 70000; i++)
        {
            var clock = new FixedClock(baseTime);
            using var actual = L2PreparedHeaders.Request(clock, TimeSpan.FromSeconds(30));
            var decoded = ZLinkEnvelopeCodec.DecodeHeader(actual);
            var h = ZLinkClientCallCodec.CreateEnvelope(clock, ZLinkMessageKind.Request, "bench", "BenchPayload", TimeSpan.FromSeconds(30)) with { CorrelationId = decoded.CorrelationId };
            using var expected = ZLinkEnvelopeCodec.EncodeHeader(h, "application/x-protobuf");
            checks++;
            if (!expected.AsSpan().SequenceEqual(actual.AsSpan())) { Console.WriteLine("FAIL counter " + decoded.CorrelationId); fail++; }
        }
        Console.WriteLine($"verify checks={checks} failures={fail}");
        return fail == 0 ? 0 : 1;
    }
}
