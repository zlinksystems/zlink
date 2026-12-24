// args: seconds bigCount. One process, one channel: answers of 1400 KiB and 1 KiB. Prints every gap without an answer and every failure.
using System.Diagnostics;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
var seconds = int.Parse(args[0]); var bigs = int.Parse(args[1]);
var builder = WebApplication.CreateBuilder(Array.Empty<string>());
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.WebHost.UseUrls("http://127.0.0.1:0");
builder.Services.AddZLinkFramework(options =>
{
    var free = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0); free.Start(); var port = ((System.Net.IPEndPoint)free.LocalEndpoint).Port; free.Stop();
    var channel = options.AddClientServerChannel("a");
    channel.Server().Listen(port).SetBindHost("127.0.0.1").SetAdvertiseHost("127.0.0.1").AddRequestHandler<Handler, Ask, Answer>();
    channel.Client().Connect($"tcp://127.0.0.1:{port}");
});
await using var app = builder.Build(); await app.StartAsync(); await Task.Delay(1500);
var client = app.Services.GetRequiredService<IZLinkRouteClient>();
var t0 = Stopwatch.GetTimestamp(); double Now() => Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
long last = 0, big = 0, small = 0, bad = 0; var done = false; var gate = new object(); var stacks = 0;
void Seen() { lock (gate) { var now = (long)Now(); if (now - last > 300) Console.WriteLine($"  gap {now - last} ms, from {last} to {now}"); last = now; } }
async Task One(int size)
{
    var from = Now();
    try { var a = await client.RequestToChannel("a", new Ask(size)).Timeout(TimeSpan.FromSeconds(30)).Async<Answer>(CancellationToken.None); if (a.Text.Length != size) throw new Exception("length"); if (size > 9999) Interlocked.Increment(ref big); else Interlocked.Increment(ref small); }
    catch (Exception e) { Interlocked.Increment(ref bad); Console.WriteLine($"  bad {(size > 9999 ? "big" : "small")} at {Now():F0} after {Now() - from:F0} ms: {e.Message}"); }
    Seen();
}
var load = Enumerable.Range(0, bigs).Select(_ => 1400 * 1024).Concat(Enumerable.Repeat(1024, 8)).Select(async size => { while (!Volatile.Read(ref done)) await One(size); }).ToArray();
while (Now() < seconds * 1000)
{
    await Task.Delay(20);
    if (Now() - Volatile.Read(ref last) > 150 && stacks < 2 && Environment.GetEnvironmentVariable("STACK") is { } tool)
    {
        stacks++; var at = Now();
        var p = Process.Start(new ProcessStartInfo(tool, $"report -p {Environment.ProcessId}") { RedirectStandardOutput = true })!;
        var text = await p.StandardOutput.ReadToEndAsync(); Console.WriteLine($"  STACKS asked at {at:F0}, had {Now():F0}");
        foreach (var t in text.Split("Thread (")) if (t.Contains("reply", StringComparison.OrdinalIgnoreCase) || t.Contains("ZLinkProcessExecutionPool.Receive")) Console.WriteLine("Thread (" + t);
    }
}
Volatile.Write(ref done, true);
Console.WriteLine($"RESULT x{bigs}: big {big}, small {small}, bad {bad} in {seconds} s");
Environment.Exit(0);
public sealed record Ask(int Size);
public sealed record Answer(string Text);
public sealed class Handler : IZLinkRequestHandler<Ask, Answer> { public ValueTask<Answer> HandleAsync(Ask r, IZLinkMessageContext c, CancellationToken t) => ValueTask.FromResult(new Answer(new string('x', r.Size))); }
